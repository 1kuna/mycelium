using System;
using System.ComponentModel;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;

namespace Mycelium.Windows;

/// One line of progress from `myce _personal-windows join`.
public sealed record StepEvent(
    [property: JsonPropertyName("step")] string Step,
    [property: JsonPropertyName("state")] string State,
    [property: JsonPropertyName("detail")] string? Detail,
    [property: JsonPropertyName("done")] long Done,
    [property: JsonPropertyName("total")] long Total);

/// A join step as the window shows it: state, what it is doing, measured
/// progress when there is some, and how long it has taken.
public sealed class JoinStep(string id, string title) : INotifyPropertyChanged
{
    public string Id { get; } = id;
    public string Title { get; } = title;

    private string state = "waiting";
    private string detail = "";
    private double percent = -1;
    private DateTime? started;
    private DateTime? finished;

    public event PropertyChangedEventHandler? PropertyChanged;

    public string State => state;
    public bool Running => state == "running";
    public bool Failed => state == "failed";
    public bool Waiting => state == "waiting";
    public string Detail => detail;
    public bool HasDetail => detail.Length > 0;
    public bool Measured => Running && percent >= 0;
    public bool Unmeasured => Running && percent < 0;
    public double Percent => Math.Max(0, percent);

    /// Segoe Fluent Icons: check, error, sync, circle.
    public string Glyph => state switch
    {
        "done" => "",
        "failed" => "",
        "running" => "",
        _ => "",
    };

    public string Elapsed
    {
        get
        {
            if (started is not DateTime from)
                return "";
            var span = (finished ?? DateTime.Now) - from;
            return span.TotalHours >= 1 ? span.ToString(@"h\:mm\:ss") : span.ToString(@"m\:ss");
        }
    }

    public void Apply(StepEvent e)
    {
        if (e.State == "running" && started == null)
            started = DateTime.Now;
        if (e.State is "done" or "failed")
        {
            started ??= DateTime.Now;
            finished = DateTime.Now;
        }
        state = e.State;
        percent = e.Total > 0 ? 100.0 * e.Done / e.Total : -1;
        detail = e.Detail ?? "";
        if (e.Total > 0)
            detail = $"{detail} · {Size(e.Done)} of {Size(e.Total)}";
        if (state == "done" && e.Detail == null)
            detail = "";
        Changed(null);
    }

    public void Tick()
    {
        if (Running)
            Changed(nameof(Elapsed));
    }

    private static string Size(long bytes) =>
        bytes >= 1L << 30 ? $"{bytes / (double)(1L << 30):0.0} GB" : $"{bytes / (1 << 20):N0} MB";

    private void Changed([CallerMemberName] string? name = null) =>
        PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(name));
}
