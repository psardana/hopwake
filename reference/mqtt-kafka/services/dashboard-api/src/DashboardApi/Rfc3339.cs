using System;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;

namespace DashboardApi;

/// <summary>
/// RFC 3339 times as the measurement API writes them: fractional seconds with
/// trailing zeros cut, "Z" for UTC, the offset kept otherwise.
/// </summary>
public static partial class Rfc3339
{
    /// <summary>The time a reading without one is given: 0001-01-01T00:00:00Z.</summary>
    public static readonly DateTimeOffset Zero = new(1, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [GeneratedRegex(@"^([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.([0-9]+))?(?:(Z)|([+-])([0-9]{2}):([0-9]{2}))\z", RegexOptions.CultureInvariant)]
    private static partial Regex Pattern();

    public static bool TryParse(string text, out DateTimeOffset at)
    {
        at = Zero;
        var m = Pattern().Match(text);
        if (!m.Success)
        {
            return false;
        }
        try
        {
            var offset = TimeSpan.Zero;
            if (!m.Groups[8].Success)
            {
                int oh = Num(m, 10), om = Num(m, 11);
                if (oh > 23 || om > 59)
                {
                    return false;
                }
                offset = new TimeSpan(oh, om, 0);
                if (m.Groups[9].Value == "-")
                {
                    offset = -offset;
                }
            }
            long ticks = 0;
            if (m.Groups[7].Success)
            {
                // 100 ns is as fine as DateTimeOffset goes; finer digits are dropped.
                var digits = m.Groups[7].Value;
                digits = digits.Length > 7 ? digits[..7] : digits.PadRight(7, '0');
                ticks = long.Parse(digits, CultureInfo.InvariantCulture);
            }
            at = new DateTimeOffset(Num(m, 1), Num(m, 2), Num(m, 3), Num(m, 4), Num(m, 5), Num(m, 6), offset).AddTicks(ticks);
            return true;
        }
        catch (ArgumentException)
        {
            at = Zero;
            return false;
        }
    }

    /// <summary>Writes the time in its own offset, fraction trimmed.</summary>
    public static string Format(DateTimeOffset at)
    {
        var sb = new StringBuilder(35);
        sb.Append(at.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture));
        long fraction = at.Ticks % TimeSpan.TicksPerSecond;
        if (fraction != 0)
        {
            sb.Append('.').Append(fraction.ToString("D7", CultureInfo.InvariantCulture).TrimEnd('0'));
        }
        var off = at.Offset;
        if (off == TimeSpan.Zero)
        {
            sb.Append('Z');
        }
        else
        {
            sb.Append(off < TimeSpan.Zero ? '-' : '+');
            var abs = off.Duration();
            sb.Append(abs.Hours.ToString("D2", CultureInfo.InvariantCulture)).Append(':')
              .Append(abs.Minutes.ToString("D2", CultureInfo.InvariantCulture));
        }
        return sb.ToString();
    }

    private static int Num(Match m, int group) => int.Parse(m.Groups[group].Value, CultureInfo.InvariantCulture);
}
