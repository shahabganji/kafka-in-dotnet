using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace E2E.Testcontainers;

/// <summary>
/// Runs the actual <c>src/Producer</c> or <c>src/Consumer</c> projects as child <c>dotnet</c> processes.
/// E2E tests use this so they exercise the same wiring that ships in the apps — never re-build a
/// parallel KafkaFlow setup inside the test.
/// </summary>
internal sealed class AppRunner : IAsyncDisposable
{
    private readonly Process _process;
    private readonly TaskCompletionSource _exited = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private AppRunner(Process process)
    {
        _process = process;
        _process.EnableRaisingEvents = true;
        _process.Exited += (_, _) => _exited.TrySetResult();
    }

    public static AppRunner StartProducer(string bootstrap, string schemaRegistry, int? maxMessages = null, int? intervalMs = null)
        => Start(ProducerCsproj, bootstrap, schemaRegistry, env =>
        {
            if (maxMessages is not null) env["Producer__MaxMessages"] = maxMessages.Value.ToString();
            if (intervalMs is not null) env["Producer__IntervalMs"] = intervalMs.Value.ToString();
        });

    public static AppRunner StartConsumer(string bootstrap, string schemaRegistry)
        => Start(ConsumerCsproj, bootstrap, schemaRegistry, _ => { });

    public Task<int> WaitForExitAsync(TimeSpan timeout, CancellationToken cancellationToken)
        => Task.Run(async () =>
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            cts.CancelAfter(timeout);
            await _exited.Task.WaitAsync(cts.Token);
            return _process.ExitCode;
        }, cancellationToken);

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (!_process.HasExited)
            {
                _process.Kill(entireProcessTree: true);
                await _exited.Task.WaitAsync(TimeSpan.FromSeconds(15));
            }
        }
        catch (Exception)
        {
            // best-effort teardown
        }
        finally
        {
            _process.Dispose();
        }
    }

    private static AppRunner Start(string csproj, string bootstrap, string schemaRegistry, Action<IDictionary<string, string?>> configureEnv)
    {
        var info = new ProcessStartInfo("dotnet", $"run --no-build --project \"{csproj}\"")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        info.Environment["ConnectionStrings__broker"] = bootstrap;
        info.Environment["SchemaRegistry__Url"] = schemaRegistry;
        configureEnv(info.Environment);

        var process = Process.Start(info)
            ?? throw new InvalidOperationException($"Failed to start {csproj}");

        var name = Path.GetFileNameWithoutExtension(csproj);
        process.OutputDataReceived += (_, e) => { if (e.Data is not null) Console.WriteLine($"[{name}] {e.Data}"); };
        process.ErrorDataReceived  += (_, e) => { if (e.Data is not null) Console.Error.WriteLine($"[{name}!] {e.Data}"); };
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        return new AppRunner(process);
    }

    private static string ProducerCsproj => Path.GetFullPath(Path.Combine(TestRoot(), "..", "..", "src", "Producer", "Producer.csproj"));
    private static string ConsumerCsproj => Path.GetFullPath(Path.Combine(TestRoot(), "..", "..", "src", "Consumer", "Consumer.csproj"));

    private static string TestRoot([CallerFilePath] string path = "") => Path.GetDirectoryName(path)!;
}
