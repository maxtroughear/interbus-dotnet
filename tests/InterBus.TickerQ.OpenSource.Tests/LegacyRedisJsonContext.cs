using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using TickerQ.Utilities.Entities;

namespace InterBus.TickerQ.Tests;

internal sealed class LegacyRedisJsonContext : JsonSerializerContext, IJsonTypeInfoResolver
{
    private static readonly DefaultJsonTypeInfoResolver Resolver = new();
    private static readonly ChildrenConverter Converter = new();

    public LegacyRedisJsonContext() : base(null)
    {
    }

    protected override JsonSerializerOptions? GeneratedSerializerOptions => null;

    public override JsonTypeInfo? GetTypeInfo(Type type) => GetTimeTickerTypeInfo(type, Options);

    JsonTypeInfo? IJsonTypeInfoResolver.GetTypeInfo(Type type, JsonSerializerOptions options) =>
        GetTimeTickerTypeInfo(type, options);

    private static JsonTypeInfo? GetTimeTickerTypeInfo(Type type, JsonSerializerOptions options)
    {
        if (type != typeof(TimeTickerEntity))
            return null;

        var typeInfo = Resolver.GetTypeInfo(type, options);
        typeInfo.Properties.Single(property => property.Name == nameof(TimeTickerEntity.Children))
            .CustomConverter = Converter;
        return typeInfo;
    }

    private sealed class ChildrenConverter : JsonConverter<ICollection<TimeTickerEntity>>
    {
        public override ICollection<TimeTickerEntity> Read(
            ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        {
            // TickerQ 10.4.0's Redis scripts can encode an empty array as an empty object.
            if (reader.TokenType == JsonTokenType.StartObject &&
                reader.Read() && reader.TokenType == JsonTokenType.EndObject)
                return [];

            if (reader.TokenType != JsonTokenType.StartArray)
                throw new JsonException("Expected an empty object or an array for time ticker children.");

            var children = new List<TimeTickerEntity>();
            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndArray)
                    return children;

                children.Add(JsonSerializer.Deserialize<TimeTickerEntity>(ref reader, options)
                    ?? throw new JsonException("Expected a time ticker child."));
            }

            throw new JsonException("Unterminated time ticker children array.");
        }

        public override void Write(
            Utf8JsonWriter writer, ICollection<TimeTickerEntity> value, JsonSerializerOptions options)
        {
            writer.WriteStartArray();
            foreach (var child in value)
                JsonSerializer.Serialize(writer, child, options);
            writer.WriteEndArray();
        }
    }
}
