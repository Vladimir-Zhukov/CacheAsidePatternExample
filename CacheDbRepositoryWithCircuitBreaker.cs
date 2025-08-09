using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Cache_Aside_Pattern;
using Polly;
using Polly.CircuitBreaker; // NuGet: Polly

/// <summary>
/// Circuit Breaker
///     Автоматически разрывает цепь вызовов к БД после 3 ошибок подряд.
///     Блокирует запросы на 30 секунд, затем пробует снова (полуоткрытое состояние).
/// Кэширование ошибок
///     Если БД вернула ошибку, она кэшируется на 30 секунд.
///     Последующие запросы получат CachedError вместо повторного вызова БД.
/// Интеграция с Polly
///     Используется библиотека Polly для удобного управления политиками.
/// Логирование
///     Сообщения о срабатывании Circuit Breaker и ретраях.
/// </summary>
public class CacheDbRepositoryWithCircuitBreaker
{
    private readonly MyCache _cache;
    private readonly MyDb _db;
    private readonly ConcurrentDictionary<string, Lazy<Task<Data>>> _requestLocks = new();
    private readonly TimeSpan _cacheExpiration = TimeSpan.FromMinutes(5);
    private readonly TimeSpan _errorCacheExpiration = TimeSpan.FromSeconds(30); // Кэшируем ошибки на 30 сек
    private readonly int _maxRetryAttempts = 2;
    private readonly AsyncCircuitBreakerPolicy _circuitBreaker;

    public CacheDbRepositoryWithCircuitBreaker(MyCache cache, MyDb db)
    {
        _cache = cache;
        _db = db;

        // Настройка Circuit Breaker (разрывает цепь после 3 ошибок подряд на 30 сек)
        _circuitBreaker = Policy
            .Handle<Exception>()
            .CircuitBreakerAsync(
                exceptionsAllowedBeforeBreaking: 3,
                durationOfBreak: TimeSpan.FromSeconds(30),
                onBreak: (ex, breakDelay) =>
                    Console.WriteLine($"Circuit BREAKER opened! Blocking DB calls for {breakDelay.TotalSeconds} sec. Error: {ex.Message}"),
                onReset: () =>
                    Console.WriteLine("Circuit BREAKER reset."),
                onHalfOpen: () =>
                    Console.WriteLine("Circuit BREAKER half-open: testing next call.")
            );
    }

    public async Task<Data> GetDataAsync(string key, CancellationToken cancellationToken = default)
    {
        try
        {
            // 1. Проверяем кэш (включая кэш ошибок)
            var cachedData = await _cache.GetAsync(key, cancellationToken);
            if (cachedData != null)
            {
                if (cachedData is CachedError error)
                    throw new InvalidOperationException($"Cached error: {error.Message}");
                return cachedData;
            }

            // 2. Используем Lazy<Task<T>> для защиты от Cache Stampede
            var lazyTask = _requestLocks.GetOrAdd(key, k =>
                new Lazy<Task<Data>>(() => GetFromDbWithResilienceAsync(k, cancellationToken)));

            var data = await lazyTask.Value;

            // 3. Удаляем задачу из словаря после завершения
            _requestLocks.TryRemove(key, out _);

            return data;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error fetching data for key '{key}': {ex.Message}");
            throw;
        }
    }

    private async Task<Data> GetFromDbWithResilienceAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            // 1. Обёртка в Circuit Breaker + Retry
            var dbData = await _circuitBreaker.ExecuteAsync(async () =>
            {
                int retryCount = 0;
                while (true)
                {
                    try
                    {
                        return await _db.GetDataAsync(key, cancellationToken);
                    }
                    catch (Exception ex) when (retryCount < _maxRetryAttempts)
                    {
                        retryCount++;
                        Console.WriteLine($"Retry {retryCount} for key '{key}': {ex.Message}");
                        await Task.Delay(100 * retryCount, cancellationToken);
                    }
                }
            });

            // 2. Успешный ответ — сохраняем в кэш
            await _cache.SetAsync(key, dbData, _cacheExpiration, cancellationToken);
            return dbData;
        }
        catch (Exception ex)
        {
            // 3. Ошибка — кэшируем её на короткое время
            await _cache.SetAsync(key, new CachedError(ex.Message), _errorCacheExpiration, cancellationToken);
            throw;
        }
    }

    private record CachedError(string Message); // Маркер для кэширования ошибок
}