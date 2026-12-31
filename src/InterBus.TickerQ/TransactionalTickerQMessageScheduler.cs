using TickerQ.Utilities;
using TickerQ.Utilities.Entities;
using TickerQ.Utilities.Interfaces.Managers;

namespace InterBus.TickerQ;

internal sealed class TransactionalTickerQMessageScheduler(ITimeTickerManager<TimeTickerEntity> manager)
    : IMessageSchedulingProvider
{
    public async Task<string> ScheduleAsync(Uri destination, byte[] payload, MessageHeaders headers,
        DateTimeOffset scheduledAt, CancellationToken cancellationToken)
    {
        var function = TickerFunctionProvider.GetFunctionName<TickerQDeliverFunction>();
        var request = new ScheduledDeliveryRequest(destination, payload, headers);
        var staged = await manager.StageAsync(new TimeTickerEntity
        {
            Function = function,
            ExecutionTime = scheduledAt.UtcDateTime,
            Request = TickerHelper.CreateTickerRequest(request, function)
        }, cancellationToken);

        return staged.Id.ToString();
    }

    public Task CancelAsync(string scheduleId, CancellationToken cancellationToken) =>
        manager.DeleteAsync(Guid.Parse(scheduleId), cancellationToken);
}
