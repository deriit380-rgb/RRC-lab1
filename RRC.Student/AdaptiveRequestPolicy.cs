using RRC.Abstractions;

namespace RRC.Student;

public sealed class AdaptiveRequestPolicy : IRequestPolicy
{
    private const int WindowSize = 64;
    private readonly double[] _recentSamples = new double[WindowSize];
    private int _sampleCount;
    private int _writeIndex;

    private double _srttMs;
    private double _rttVarMs;
    private bool _hasObservation;

    private int _consecutiveTimeouts;
    private double _timeoutRateEma;
    private int _activeRetryBudget = 20;
    private const int MaxRetryBudget = 100;

    public TimeSpan GetTimeout(RequestContext context, Random random)
    {
        double baseTimeoutMs;

        if (!_hasObservation)
        {
            // Консервативный стартовый таймаут на случай еще неизвестной задержки сервера
            baseTimeoutMs = 500.0;
        }
        else if (context.Attempt == 1 && _timeoutRateEma < 0.05 && _consecutiveTimeouts == 0 && _sampleCount >= 16)
        {
            // Детектируем "икоту" (rare outliers): если P99 заметно (> 2x) выше P90 при здоровой системе,
            // ставим таймаут первой попытки между P95 и P99, чтобы быстро перепослать редкий зависший запрос.
            // В остальных случаях берем надежный запас над P95/P99, чтобы не плодить лишние попытки.
            double jacobsonRto = _srttMs + 4.0 * Math.Max(_rttVarMs, _srttMs * 0.15);
            double p90 = GetPercentile(0.90);
            double p95 = GetPercentile(0.95);
            double p99 = GetPercentile(0.99);

            if (p99 > p90 * 2.2)
            {
                baseTimeoutMs = Math.Max(p90 * 1.35, p95 * 1.10);
            }
            else
            {
                baseTimeoutMs = Math.Max(jacobsonRto, Math.Max(p95 * 1.35, p99 * 1.15));
            }
        }
        else
        {
            double jacobsonRto = _srttMs + 4.0 * Math.Max(_rttVarMs, _srttMs * 0.15);
            double p95 = GetPercentile(0.95);
            double p99 = GetPercentile(0.99);

            baseTimeoutMs = Math.Max(jacobsonRto, Math.Max(p95 * 1.35, p99 * 1.15));
        }

        // Если идут подряд таймауты (спайк нагрузки), экспоненциально расширяем таймаут (Karn's algorithm)
        if (_consecutiveTimeouts > 0)
        {
            double backoffFactor = Math.Pow(1.5, Math.Min(_consecutiveTimeouts, 6));
            baseTimeoutMs *= backoffFactor;
        }

        // Для повторных попыток одного и того же запроса даем больше времени,
        // так как предыдущая попытка уже не уложилась в стандартный таймаут
        if (context.Attempt > 1)
        {
            double attemptMultiplier = 1.0 + 0.5 * (context.Attempt - 1);
            baseTimeoutMs *= attemptMultiplier;
        }

        // Ограничиваем разумными пределами (от 5 мс до 15 секунд)
        double clampedMs = Math.Clamp(baseTimeoutMs, 5.0, 15_000.0);
        return TimeSpan.FromMilliseconds(clampedMs);
    }

    public RetryDecision OnResult(RequestObservation observation, Random random)
    {
        double elapsedMs = Math.Max(1.0, observation.Elapsed.TotalMilliseconds);

        if (observation.Outcome == RequestOutcome.Success)
        {
            _consecutiveTimeouts = 0;
            _timeoutRateEma = 0.95 * _timeoutRateEma;

            // Пополняем бюджет ретраев при каждом успешном ответе
            _activeRetryBudget = Math.Min(MaxRetryBudget, _activeRetryBudget + 1);

            UpdateLatencyEstimates(elapsedMs, isTimeout: false);
            return RetryDecision.NoRetry();
        }

        // Обработка Timeout
        _consecutiveTimeouts++;
        _timeoutRateEma = 0.95 * _timeoutRateEma + 0.05 * 1.0;

        // Если таймаут оказался больше текущей оценки SRTT, слегка подтягиваем оценку вверх,
        // чтобы следующие запросы не ставили заведомо слишком маленький таймаут
        if (!_hasObservation || elapsedMs > _srttMs)
        {
            UpdateLatencyEstimates(elapsedMs * 1.25, isTimeout: true);
        }

        // Максимум 3 повторные попытки (всего до 4 попыток на запрос)
        const int maxRetries = 3;
        if (observation.Attempt > maxRetries)
        {
            return RetryDecision.NoRetry();
        }

        // Защита от каскадной перегрузки (Retry Storm):
        if (observation.Attempt >= 2 && (_activeRetryBudget <= 0 || _timeoutRateEma > 0.5))
        {
            return RetryDecision.NoRetry();
        }

        if (_timeoutRateEma > 0.80 && _consecutiveTimeouts > 10)
        {
            return RetryDecision.NoRetry();
        }

        // Тратим токен бюджета ретраев (один ретрай стоит 4 успешных запроса -> не более ~20-25% доп. нагрузки)
        _activeRetryBudget = Math.Max(-10, _activeRetryBudget - 4);

        // Если это одиночный выброс при здоровой системе (первая попытка и низкий timeoutRateEma),
        // ретраим быстро; если же растут таймауты (перегрузка), используем Exponential Backoff + Jitter
        double delayMs;
        if (observation.Attempt == 1 && _timeoutRateEma < 0.08 && _consecutiveTimeouts <= 2)
        {
            double fastScale = _hasObservation ? Math.Max(2.0, _srttMs * 0.10) : 15.0;
            double jitter = 0.5 + random.NextDouble();
            delayMs = Math.Clamp(fastScale * jitter, 1.0, 200.0);
        }
        else
        {
            double referenceScale = _hasObservation ? Math.Max(10.0, _srttMs * 0.25) : 30.0;
            double expDelay = referenceScale * Math.Pow(2.0, observation.Attempt - 1);

            if (_timeoutRateEma > 0.15)
            {
                expDelay *= 1.0 + 3.0 * _timeoutRateEma;
            }

            double jitter = 0.5 + random.NextDouble(); // [0.5, 1.5)
            delayMs = Math.Clamp(expDelay * jitter, 5.0, 5_000.0);
        }

        return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(delayMs));
    }

    private void UpdateLatencyEstimates(double sampleMs, bool isTimeout)
    {
        if (!_hasObservation)
        {
            _srttMs = sampleMs;
            _rttVarMs = sampleMs * 0.5;
            _hasObservation = true;
        }
        else if (!isTimeout)
        {
            const double alpha = 0.125;
            const double beta = 0.25;
            double diff = Math.Abs(_srttMs - sampleMs);
            _rttVarMs = (1.0 - beta) * _rttVarMs + beta * diff;
            _srttMs = (1.0 - alpha) * _srttMs + alpha * sampleMs;
        }
        else
        {
            // При таймауте мягко сдвигаем оценку вверх
            _srttMs = Math.Max(_srttMs, sampleMs);
            _rttVarMs = Math.Max(_rttVarMs, sampleMs * 0.25);
        }

        _recentSamples[_writeIndex] = sampleMs;
        _writeIndex = (_writeIndex + 1) % WindowSize;
        if (_sampleCount < WindowSize)
        {
            _sampleCount++;
        }
    }

    private double GetPercentile(double percentile)
    {
        if (_sampleCount == 0)
        {
            return _srttMs;
        }

        Span<double> buffer = stackalloc double[_sampleCount];
        for (int i = 0; i < _sampleCount; i++)
        {
            buffer[i] = _recentSamples[i];
        }

        buffer.Sort();
        int index = (int)Math.Ceiling(percentile * _sampleCount) - 1;
        index = Math.Clamp(index, 0, _sampleCount - 1);
        return buffer[index];
    }
}
