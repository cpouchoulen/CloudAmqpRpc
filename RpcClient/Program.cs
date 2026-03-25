using Microsoft.Extensions.Configuration;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Collections.Concurrent;
using System.Text;

Console.WriteLine("********************** CLIENT (WEB API)  ********************* ");


var config = new ConfigurationBuilder()
    .AddJsonFile("appsettings.json", optional: false)
    .AddEnvironmentVariables()
    .Build();

var rabbitConnection = config.GetConnectionString("RabbitMQ");

var factory = new ConnectionFactory
{
    Uri = new Uri(rabbitConnection)
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

const string replyQueueName = "amq.rabbitmq.reply-to";

// Diccionario para rastrear peticiones pendientes por CorrelationId
var pendingRequests = new ConcurrentDictionary<string, TaskCompletionSource<string>>();

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (model, ea) =>
{
    var cid = ea.BasicProperties.CorrelationId;

    // Si el ID existe en nuestro diccionario, completamos esa tarea específica
    if (!string.IsNullOrEmpty(cid) && pendingRequests.TryRemove(cid, out var tcs))
    {
        tcs.TrySetResult(Encoding.UTF8.GetString(ea.Body.ToArray()));
    }
    await Task.CompletedTask;
};

// Consumir de la cola especial Direct Reply-to
await channel.BasicConsumeAsync(queue: replyQueueName, autoAck: true, consumer: consumer);

while (true)
{
    Console.WriteLine("\nGive me a number so i can calc fibo (or press Enter to exit): ");
    //   string? x = Console.ReadLine();
    Random random = new Random();
    // Generate a random number between 1 and 10 (inclusive of 1, exclusive of 11)
    int number = 0;
    string x = Console.ReadLine();
    if(!Int32.TryParse(x,out number))  break;

    // --- CAMBIOS CLAVE AQUÍ ---
    // 1. Crear un ID único por CADA mensaje
    string correlationId = Guid.NewGuid().ToString();

    // 2. Crear un nuevo canal de espera (TCS) por CADA mensaje
    var tcs = new TaskCompletionSource<string>();

    // 3. Registrar la petición antes de enviarla
    pendingRequests[correlationId] = tcs;

    var props = new BasicProperties
    {
        CorrelationId = correlationId,
        ReplyTo = replyQueueName
    };

    Console.WriteLine($"[Client] {props.CorrelationId} Sending: {x}");

    await channel.BasicPublishAsync(
        exchange: string.Empty,
        routingKey: "rpc_queue",
        mandatory: true,
        basicProperties: props,
        body: Encoding.UTF8.GetBytes(x));

    try
    {
        // Esperar la respuesta específica de esta iteración
        var response = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(120));
        Console.WriteLine($"[Client] Answer from server: {response}");
        Console.WriteLine("********************\n");
    }
    catch (TimeoutException)
    {
        Console.WriteLine("[Client] Error: El servidor tardó demasiado en responder.");
        pendingRequests.TryRemove(correlationId, out _);
    }
}