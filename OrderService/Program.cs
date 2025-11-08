using OrderService.Services;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddHostedService<KafkaConsumerService>(provider =>
    new KafkaConsumerService(builder.Configuration["KAFKA__BOOTSTRAPSERVERS"] ?? "kafka:9092"));

var app = builder.Build();
app.Run();
