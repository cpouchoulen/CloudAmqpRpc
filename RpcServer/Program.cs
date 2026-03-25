using Microsoft.Extensions.Configuration;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

Console.WriteLine("**********************   SERVER (REM OPERATOR)  ********************* ");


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

const string requestQueue = "rpc_queue";

// Declaramos la cola donde recibiremos peticiones
await channel.QueueDeclareAsync(queue: requestQueue, durable: false, exclusive: false, autoDelete: false);
await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (model, ea) =>
{
    var body = ea.Body.ToArray();
    var props = ea.BasicProperties;
    var message = Encoding.UTF8.GetString(body);

    Console.WriteLine($"[Server] RECEIVED request from client ({props.CorrelationId}): {message}");

    // Lógica de negocio (ejemplo: revertir el texto)
    int n= 0;
    if (!Int32.TryParse(message, out n) || n > 45)
    {
        Console.WriteLine("I am an old piece of junk, that number is TOO BIG or INVALID, i will calculate the fibo of 40 instead");
        n = 40;
    }
    else
    {
        Console.WriteLine("Cool, I can handle that.... ");
    }
    Console.WriteLine($"Calculating Fibonacci of {n}...");
    long fibo = Fibonacci(n);
    Console.WriteLine($"Fibonacci of {n} is {fibo}");
    Console.WriteLine("********************\n");
    string response = $"proccesing...: {new string(fibo.ToString())}";
    var responseBytes = Encoding.UTF8.GetBytes(response);

    // IMPORTANTE: Direct Reply-to usa la propiedad ReplyTo del mensaje original
    var replyProps = new BasicProperties { CorrelationId = props.CorrelationId };

    await channel.BasicPublishAsync(
        exchange: string.Empty,
        routingKey: props.ReplyTo!, // Aquí ocurre la magia de Direct Reply-to
        mandatory: true,
        basicProperties: replyProps,
        body: responseBytes);

    await channel.BasicAckAsync(deliveryTag: ea.DeliveryTag, multiple: false);
};

await channel.BasicConsumeAsync(requestQueue, autoAck: false, consumer: consumer);
Console.WriteLine(" [Server] Waiting for requets... Press Enter to abort.");
Console.ReadLine();


long Fibonacci(int n)
{
   
    if (n <= 1) return n;
    return Fibonacci(n - 1) + Fibonacci(n - 2);
}