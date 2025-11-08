using UserRegistration.Services;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddSingleton(new KafkaProducerService(builder.Configuration["KAFKA__BOOTSTRAPSERVERS"] ?? "kafka:9092"));

var app = builder.Build();

app.MapPost("/users", async (User user, KafkaProducerService producer) =>
{
    await producer.ProduceAsync("user.created", System.Text.Json.JsonSerializer.Serialize(user));
    return Results.Ok(user);
});

app.Run();

public record User(string Id, string Name, string Email);
