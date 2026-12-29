using System.Buffers.Text;
using System.Globalization;
using System.Text;

namespace InterBus.AzureServiceBus;

internal static class AzureServiceBusScheduleId
{
    public static string Encode(string entityPath, long sequenceNumber) =>
        $"asb:v1:{Base64Url.EncodeToString(Encoding.UTF8.GetBytes(entityPath))}:{sequenceNumber.ToString(CultureInfo.InvariantCulture)}";

    public static (string EntityPath, long SequenceNumber) Decode(string scheduleId)
    {
        var parts = scheduleId?.Split(':');
        if (parts is { Length: 4 } && parts[0] == "asb" && parts[1] == "v1" &&
            long.TryParse(parts[3], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var sequence))
        {
            try
            {
                var path = new UTF8Encoding(false, true).GetString(Base64Url.DecodeFromChars(parts[2]));
                if (!string.IsNullOrWhiteSpace(path) && !path.Any(char.IsControl) &&
                    Encode(path, sequence) == scheduleId)
                    return (path, sequence);
            }
            catch (FormatException) { }
            catch (DecoderFallbackException) { }
        }
        throw new ArgumentException("Invalid Azure Service Bus schedule ID or unsupported version", nameof(scheduleId));
    }
}
