using System.Reflection;
using Xunit;

namespace LatticeDB.Tests;

internal static class Program
{
    public static int Main(string[] args)
    {
        string? filter = args.Length > 0 ? args[0] : null;
        int passed = 0;
        int failed = 0;

        foreach (Type type in typeof(Program).Assembly.GetTypes())
        {
            var facts = type
                .GetMethods(BindingFlags.Public | BindingFlags.Instance)
                .Where(m => m.GetCustomAttribute<FactAttribute>() is not null)
                .ToArray();
            if (facts.Length == 0) continue;

            foreach (MethodInfo method in facts)
            {
                string fullName = $"{type.FullName}.{method.Name}";
                if (filter is not null && !fullName.Contains(filter, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                Console.Write($"  Running {method.Name} ... ");
                Console.Out.Flush();
                var sw = System.Diagnostics.Stopwatch.StartNew();
                try
                {
                    object instance = Activator.CreateInstance(type)!;
                    object? ret = method.Invoke(instance, null);
                    if (ret is Task t) t.GetAwaiter().GetResult();
                    if (instance is IDisposable d) d.Dispose();
                    sw.Stop();
                    Console.WriteLine($"PASS [{sw.ElapsedMilliseconds} ms]");
                    passed++;
                }
                catch (TargetInvocationException tie)
                {
                    sw.Stop();
                    Exception inner = tie.InnerException ?? tie;
                    Console.WriteLine($"FAIL [{sw.ElapsedMilliseconds} ms]\n    {inner.GetType().Name}: {inner.Message}\n{inner.StackTrace}");
                    failed++;
                }
            }
        }

        Console.WriteLine($"\nSummary: {passed} passed, {failed} failed.");
        return failed == 0 ? 0 : 1;
    }
}
