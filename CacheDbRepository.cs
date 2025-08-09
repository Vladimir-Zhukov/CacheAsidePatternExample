using Cache_Aside_Pattern;
using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;

    
/// <summary>
///  Обработку исключений (если кэш или БД упадут)
///  Автоматическую очистку словаря (чтобы не копить мертвые ключи)
///  Политику повторных попыток (Retry для БД)
///  Настройку времени жизни кэша
/// </summary>
public class CacheDbRepository
{
    private readonly MyCache _cache;
    private readonly MyDb _db;
    private readonly ConcurrentDictionary<string, Lazy<Task<Data>>> _requestLocks = new();
    private readonly TimeSpan _cacheExpiration = TimeSpan.FromMinutes(5);
    private readonly int _maxRetryAttempts = 2;

    public CacheDbRepository(MyCache cache, MyDb db)
    {
        _cache = cache;
        _db = db;
    }

    public async Task<Data> GetDataAsync(string key, CancellationToken cancellationToken = default)
    {
        try
        {
            // 1. Проверяем кэш в первую очередь (если он быстрый)
            var cachedData = await _cache.GetAsync(key, cancellationToken);
            if (cachedData != null)
                return cachedData;

            // 2. Если в кэше нет, используем Lazy<Task<T>> для предотвращения "Cache Stampede"
            var lazyTask = _requestLocks.GetOrAdd(key, k =>
                new Lazy<Task<Data>>(() => GetFromDbWithRetryAsync(k, cancellationToken)));

            var data = await lazyTask.Value;

            // 3. Удаляем задачу из словаря после завершения (чтобы не копить ключи)
            _requestLocks.TryRemove(key, out _);

            return data;
        }
        catch (Exception ex)
        {
            // Логируем ошибку и пробрасываем дальше
            Console.WriteLine($"Error fetching data for key '{key}': {ex.Message}");
            throw;
        }
    }

    private async Task<Data> GetFromDbWithRetryAsync(string key, CancellationToken cancellationToken)
    {
        int retryCount = 0;
        while (true)
        {
            try
            {
                // 1. Запрашиваем данные из БД
                var dbData = await _db.GetDataAsync(key, cancellationToken);

                // 2. Сохраняем в кэш (в фоне, без ожидания)
                _ = _cache.SetAsync(key, dbData, _cacheExpiration, cancellationToken);

                return dbData;
            }
            catch (Exception ex) when (retryCount < _maxRetryAttempts)
            {
                retryCount++;
                Console.WriteLine($"Retry {retryCount} for key '{key}': {ex.Message}");
                await Task.Delay(100 * retryCount, cancellationToken); // Экспоненциальная задержка?
            }
            catch
            {
                // Если все попытки исчерпаны — удаляем задачу из словаря и бросаем исключение
                _requestLocks.TryRemove(key, out _);
                throw;
            }
        }
    }
}
