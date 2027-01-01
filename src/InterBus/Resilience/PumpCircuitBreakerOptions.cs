using InterBus.Dispatching;

namespace InterBus.Resilience;

/// <summary>Configures a consumer's intake circuit using outcomes from the dispatch middleware it wraps.</summary>
public sealed class PumpCircuitBreakerOptions
{
    /// <summary>The window used to measure dispatch outcomes. Defaults to 30 seconds.</summary>
    public TimeSpan SamplingDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>The minimum number of outcomes required in the sampling window. Defaults to 20.</summary>
    public int MinimumThroughput { get; set; } = 20;

    /// <summary>The failure fraction at or above which intake pauses. Defaults to 0.5.</summary>
    public double FailureThreshold { get; set; } = 0.5;

    /// <summary>How long intake remains paused before ordinary intake resumes. Defaults to 30 seconds.</summary>
    public TimeSpan BreakDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Classifies non-successful dispatch outcomes. By default, dispositions with an exception count as failures.</summary>
    /// <remarks>Called synchronously before settlement. The classifier should return promptly and may be invoked concurrently.</remarks>
    public Func<DispatchResult, bool> IsFailure { get; set; } = result => result.Exception is not null;

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(SamplingDuration, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MinimumThroughput);
        if (!double.IsFinite(FailureThreshold) || FailureThreshold is <= 0 or > 1)
            throw new ArgumentOutOfRangeException(nameof(FailureThreshold));
        if (BreakDuration <= TimeSpan.Zero || BreakDuration.TotalMilliseconds > uint.MaxValue - 1)
            throw new ArgumentOutOfRangeException(nameof(BreakDuration));
        ArgumentNullException.ThrowIfNull(IsFailure);
    }
}
