using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using static System.Runtime.InteropServices.JavaScript.JSType;

namespace Cache_Aside_Pattern
{
    public class Data
    {
    }

    public class MyCache
    {


        public Task<Data> GetAsync(string key)
        {
            return Task.FromResult(new Data());
        }

        public Task<Data> GetAsync(string key, CancellationToken token)
        {
            return Task.FromResult(new Data());
        }

        public Task SetAsync (string key, Data dbData, TimeSpan span)
        {
            return Task.FromResult(new Data());
        }

        internal async Task SetAsync(string key, Data dbData, TimeSpan cacheExpiration, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }
    }

    public class MyDb
    {
        public Task<Data> GetDataAsync(string key)
        {
            return Task.FromResult(new Data());
        }

        public Task<Data> GetDataAsync(string key, CancellationToken token)
        {
            return Task.FromResult(new Data());
        }
    }

    internal class CacheAsidePattern
    {
        private readonly MyCache  _cache;
        private readonly MyDb _db;

        /// <summary>
        /// Простой вариант (Cache-Aside Pattern)
        /// Сначала проверяем кэш, если данных нет — идём в БД и обновляем кэш.
        /// </summary>
        public async Task<Data> GetDataAsync(string key)
        {
            // 1. Пробуем получить из кэша
            var cachedData = await _cache.GetAsync(key);
            if (cachedData != null)
                return cachedData;

            // 2. Если в кэше нет, запрашиваем БД
            var dbData = await _db.GetDataAsync(key);

            // 3. Сохраняем в кэш (не блокируя основной поток)
            _ = _cache.SetAsync(key, dbData, TimeSpan.FromMinutes(5));

            return dbData;
        }

        /// <summary>
        /// Параллельный запрос (Cache-Aside + Race Condition Avoidance)
        /// </summary>
        public async Task<Data> GetDataFastAsync(string key)
        {
            // Запускаем оба запроса параллельно
            var cacheTask = _cache.GetAsync(key);
            var dbTask = _db.GetDataAsync(key);

            // Ожидаем завершения хотя бы одного
            var completedTask = await Task.WhenAny(cacheTask, dbTask);

            if (completedTask == cacheTask && cacheTask.Result != null)
            {
                // Если данные есть в кэше — возвращаем их
                return cacheTask.Result;
            }

            // Иначе ждём БД (если кэш был медленнее, но всё равно пустой)
            var dbData = await dbTask;

            // Обновляем кэш (в фоне)
            _ = _cache.SetAsync(key, dbData, TimeSpan.FromMinutes(5));

            return dbData;
        }

        /// <summary>
        /// С таймаутами (чтобы не ждать слишком долго)
        /// </summary>
        public async Task<Data> GetDataWithTimeoutAsync(string key, TimeSpan cacheTimeout)
        {
            using var cts = new CancellationTokenSource(cacheTimeout);

            try
            {
                // Пытаемся быстро получить из кэша
                var cachedData = await _cache.GetAsync(key, cts.Token);
                if (cachedData != null)
                    return cachedData;
            }
            catch (OperationCanceledException)
            {
                // Кэш отвечал слишком долго — игнорируем и идём в БД
            }

            var dbData = await _db.GetDataAsync(key);
            _ = _cache.SetAsync(key, dbData, TimeSpan.FromMinutes(5));

            return dbData;
        }

        private readonly ConcurrentDictionary<string, Lazy<Task<Data>>> _requestLocks = new();

        /// <summary>
        /// С использованием Lazy<T> для предотвращения "Cache Stampede"
        /// Если много запросов приходят одновременно, можно избежать повторных запросов в БД:
        /// 
        /// Cache Stampede (также известная как Dog-piling или Cache Thrashing) — это проблема в системах кэширования, 
        /// когда при одновременном истечении срока действия (или неожиданном удалении) большого количества кэшированных данных 
        /// множество запросов пытаются пересчитать эти данные одновременно, что приводит к резкой нагрузке на систему 
        /// (например, на базу данных или внешний API).
        /// </summary>
        public async Task<Data> GetDataWithLockAsync(string key)
        {
            var lazyTask = _requestLocks.GetOrAdd(key, k =>
                new Lazy<Task<Data>>(async () =>
                {
                    var cachedData = await _cache.GetAsync(k);
                    if (cachedData != null)
                        return cachedData;

                    var dbData = await _db.GetDataAsync(k);
                    await _cache.SetAsync(k, dbData, TimeSpan.FromMinutes(5));
                    return dbData;
                }));

            try
            {
                return await lazyTask.Value;
            }
            finally
            {
                _requestLocks.TryRemove(key, out _);
            }
        }
    }
}
