using InterBus.Consuming;

namespace InterBus.Dispatching;

/// <summary>Observes the final dispatch result after dispatch middleware finishes.</summary>
/// <remarks>Observers run in the dispatch scope, before settlement. They should return promptly
/// and must not wait for a pump operation that drains the delivery being observed.</remarks>
public interface IDispatchOutcomeObserver
{
    /// <summary>Receives the final outcome for a dispatch that was not canceled.</summary>
    /// <param name="consumer">The consumer whose dispatch completed.</param>
    /// <param name="result">The final dispatch disposition.</param>
    void Observe(ConsumerDescriptor consumer, DispatchResult result);
}
