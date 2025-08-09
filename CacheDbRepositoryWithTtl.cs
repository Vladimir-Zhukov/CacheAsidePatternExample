using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Polly;
using Microsoft.Extensions.Caching.Distributed; // NuGet: Microsoft.Extensions.Caching.StackExchangeRedis
using Newtonsoft.Json;
using Cache_Aside_Pattern;
using Polly.CircuitBreaker;
using Polly.Caching; // NuGet: Newtonsoft.Json


/// <summary>
/// Персистентный кэш
///     Используем IDistributedCache(поддерживает Redis, SQL Server, NCache)
///     Данные сериализуются в JSON с мета-информацией
/// Гибкая система TTL
///     Разное время жизни для:
///         Успешных данных(_successCacheTtl)
///         Ошибок(_errorCacheTtl)
///         Устаревших данных(_staleDataTtl)
/// Поддержка "stale" данных
///     Если БД недоступна, можно вернуть устаревшие данные (если allowStale = true)
/// Улучшенная сериализация
///     В кэш сохраняется не только данные, но и их состояние (ошибка, устаревание)
/// Интеграция с Polly Cache
///     Добавлена политика кэширования для многоуровневой работы
/// </summary>
public class CacheDbRepositoryWithTtl
{
    private readonly IDistributedCache _persistentCache; // Redis, SQL Server, etc
    private readonly MyDb _db;
    private readonly ConcurrentDictionary<string, Lazy<Task<Data>>> _requestLocks = new();

    // Политики TTL (можно настраивать через конфиг)
    private readonly TimeSpan _successCacheTtl = TimeSpan.FromMinutes(5);
    private readonly TimeSpan _errorCacheTtl = TimeSpan.FromSeconds(30);
    private readonly TimeSpan _staleDataTtl = TimeSpan.FromHours(1); // Для устаревших, но допустимых данных

    private readonly AsyncCircuitBreakerPolicy _circuitBreaker;
    private readonly AsyncCachePolicy _cachePolicy;

    public CacheDbRepository(IDistributedCache persistentCache, MyDb db)
    {
        _persistentCache = persistentCache;
        _db = db;

        // Инициализация Circuit Breaker
        _circuitBreaker = Policy
            .Handle<Exception>()
            .CircuitBreakerAsync(3, TimeSpan.FromSeconds(30));

        // Политика многоуровневого кэширования
        _cachePolicy = Policy.CacheAsync(
            new DistributedCachePolicy(_persistentCache),
            TimeSpan.MaxValue); // TTL управляется вручную
    }

    public async Task<Data> GetDataAsync(string key, bool allowStale = false, CancellationToken ct = default)
    {
        try
        {
            // 1. Пытаемся получить данные из кэша
            var (data, cacheStatus) = await GetFromCacheAsync(key, ct);

            // 2. Если есть валидные данные - возвращаем
            if (cacheStatus == CacheStatus.Valid || (allowStale && cacheStatus == CacheStatus.Stale))
                return data!;

            // 3. Защита от Cache Stampede
            var lazyTask = _requestLocks.GetOrAdd(key, k =>
                new Lazy<Task<Data>>(() => GetFromDbWithResilienceAsync(k, allowStale, ct)));

            data = await lazyTask.Value;
            _requestLocks.TryRemove(key, out _);

            return data;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[Error] Key: {key}, Message: {ex.Message}");
            throw;
        }
    }

    private async Task<(Data? data, CacheStatus status)> GetFromCacheAsync(string key, CancellationToken ct)
    {
        var cached = await _persistentCache.GetStringAsync(key, ct);
        if (cached == null) return (null, CacheStatus.Missing);

        try
        {
            var wrapper = JsonConvert.DeserializeObject<CacheWrapper>(cached);

            return wrapper switch
            {
                { IsError: true } => (null, CacheStatus.Error),
                { IsStale: true } => (wrapper.Data, CacheStatus.Stale),
                _ => (wrapper.Data, CacheStatus.Valid)
            };
        }
        catch
        {
            return (null, CacheStatus.Missing);
        }
    }

    private async Task<Data> GetFromDbWithResilienceAsync(string key, bool allowStale, CancellationToken ct)
    {
        try
        {
            // 1. Пробуем получить свежие данные через Circuit Breaker
            var dbData = await _circuitBreaker.ExecuteAsync(() => _db.GetDataAsync(key, ct));

            // 2. Успешный ответ - сохраняем с нормальным TTL
            await CacheDataAsync(key, dbData, isError: false, isStale: false);
            return dbData;
        }
        catch (Exception ex)
        {
            // 3. Проверяем, есть ли устаревшие данные в кэше
            var (staleData, _) = await GetFromCacheAsync(key, ct);
            if (allowStale && staleData != null)
            {
                Console.WriteLine($"[Fallback] Using stale data for {key}");
                return staleData;
            }

            // 4. Кэшируем ошибку
            await CacheDataAsync(key, null, isError: true, isStale: false);
            throw;
        }
    }

    private async Task CacheDataAsync(string key, Data? data, bool isError, bool isStale)
    {
        var wrapper = new CacheWrapper
        {
            Data = data,
            IsError = isError,
            IsStale = isStale,
            CachedAt = DateTime.UtcNow
        };

        var ttl = isError ? _errorCacheTtl :
                 isStale ? _staleDataTtl :
                 _successCacheTtl;

        await _persistentCache.SetStringAsync(
            key,
            JsonConvert.SerializeObject(wrapper),
            new DistributedCacheEntryOptions { AbsoluteExpirationRelativeToNow = ttl });
    }

    // Вспомогательные классы
    private class CacheWrapper
    {
        public Data? Data { get; set; }
        public bool IsError { get; set; }
        public bool IsStale { get; set; }
        public DateTime CachedAt { get; set; }
    }

    private enum CacheStatus { Valid, Stale, Error, Missing }
}