using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace InterBus.Dispatching;

public class Dispatcher(IServiceScopeFactory scopeFactory)
{
    public async Task DispatchAsync(DispatchContext context, CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var serviceProvider = scope.ServiceProvider;
        var executor = serviceProvider.GetRequiredService<DispatchPipelineExecutor>();
        try
        {
            await executor.ExecuteAsync(context, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch (Exception error)
        {
            Observe(DispatchResult.Release(error));
            throw;
        }

        Observe(context.Result);

        void Observe(DispatchResult result)
        {
            if (cancellationToken.IsCancellationRequested) return;
            try
            {
                foreach (var observer in serviceProvider.GetKeyedServices<IDispatchOutcomeObserver>(context.Descriptor.ConsumerType))
                {
                    try { observer.Observe(context.Descriptor, result); }
                    catch (Exception error) { LogObserverFailure(error); }
                }
            }
            catch (Exception error) { LogObserverFailure(error); }
        }

        void LogObserverFailure(Exception error) => serviceProvider.GetService<ILogger<Dispatcher>>()?
            .LogError(error, "InterBus: dispatch outcome observer failed for {Consumer}", context.Descriptor.ConsumerType);
    }
}
