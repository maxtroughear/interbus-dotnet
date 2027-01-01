namespace InterBus.Tests.Common;

public sealed class ManualClock : TimeProvider
{
    private readonly object _gate = new();
    private DateTimeOffset _now = DateTimeOffset.Parse("2026-01-01T00:00:00Z");
    private readonly List<Timer> _timers = [];
    public int TimerCount { get { lock (_gate) return _timers.Count; } }
    public override long TimestampFrequency => TimeSpan.TicksPerSecond;
    public override long GetTimestamp() { lock (_gate) return _now.Ticks; }
    public override DateTimeOffset GetUtcNow() { lock (_gate) return _now; }
    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new Timer(this, callback, state);
        lock (_gate) { _timers.Add(timer); timer.Change(dueTime, period); }
        return timer;
    }
    public void Advance(TimeSpan duration)
    {
        Timer[] timers;
        lock (_gate) { _now += duration; timers = _timers.ToArray(); }
        foreach (var timer in timers) timer.Fire();
    }
    private sealed class Timer(ManualClock clock, TimerCallback callback, object? state) : ITimer
    {
        private DateTimeOffset? _due;
        private TimeSpan _period;
        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            lock (clock._gate)
            {
                _due = dueTime == Timeout.InfiniteTimeSpan ? null : clock._now + dueTime;
                _period = period;
            }
            return true;
        }
        public void Fire()
        {
            lock (clock._gate)
            {
                if (_due is null || _due > clock._now) return;
                _due = _period == Timeout.InfiniteTimeSpan ? null : clock._now + _period;
            }
            callback(state);
        }
        public void Dispose() { lock (clock._gate) { _due = null; clock._timers.Remove(this); } }
        public ValueTask DisposeAsync() { Dispose(); return ValueTask.CompletedTask; }
    }
}
