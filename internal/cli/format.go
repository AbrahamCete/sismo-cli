package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/AbrahamCete/sismo-cli/internal/sismo"
)

// sanitizeText removes ANSI escape sequences (CSI/OSC/ESC), ASCII/C1 control chars,
// Unicode BiDi overrides/isolates/marks, and Unicode line/paragraph separators.
func sanitizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	runes := []rune(s)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if r == 0x1b {
			if i+1 < len(runes) {
				next := runes[i+1]
				if next == '[' {
					i += 2
					for i < len(runes) && (runes[i] < 0x40 || runes[i] > 0x7e) {
						i++
					}
					continue
				}
				if next == ']' {
					i += 2
					for i < len(runes) {
						if runes[i] == 0x07 {
							break
						}
						if runes[i] == 0x1b && i+1 < len(runes) && runes[i+1] == '\\' {
							i++
							break
						}
						i++
					}
					continue
				}
				i++
			}
			continue
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			if r == '\t' || r == '\n' || r == '\r' {
				b.WriteByte(' ')
			}
			continue
		}
		if r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) ||
			(r >= 0x2066 && r <= 0x2069) ||
			r == 0x2028 || r == 0x2029 {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// writeContext writes data to w while honoring ctx cancellation (M14), so a CLI
// command blocked on an unread stdout pipe terminates promptly on SIGTERM/SIGINT.
func writeContext(ctx context.Context, w io.Writer, data []byte) error {
	if ctx == nil || ctx.Done() == nil {
		_, err := w.Write(data)
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() {
		_, err := w.Write(data)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// writeJSON encodes v as pretty JSON with terminal display-control escaping (L11).
func writeJSON(ctx context.Context, w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	return writeContext(ctx, w, escapeJSONDisplayControls(buf.Bytes()))
}

func fallbackDash(s string) string {
	c := sanitizeText(strings.TrimSpace(s))
	if c == "" {
		return "-"
	}
	return c
}

func formatMag(m *float64) string {
	if m == nil {
		return "-"
	}
	return fmt.Sprintf("%.1f", *m)
}

func formatDepth(d *float64) string {
	if d == nil {
		return "-"
	}
	if *d == float64(int(*d)) {
		return fmt.Sprintf("%.0f km", *d)
	}
	return fmt.Sprintf("%.1f km", *d)
}

func formatDist(d *float64) string {
	if d == nil {
		return "-"
	}
	return fmt.Sprintf("%.1f km", *d)
}

func renderEventListHuman(ctx context.Context, w io.Writer, res *sismo.EventListResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "IGN Sismología — dataset: %s (%s)\n", sanitizeText(res.Dataset), sanitizeText(res.Coverage))
	fmt.Fprintf(&buf, "Showing %d of %d matching event(s) (dataset total: %d) | retrieved %s\n",
		res.Count, res.TotalMatching, res.TotalDataset, sanitizeText(res.RetrievedAt))
	if res.Center != nil && res.RadiusKm != nil {
		fmt.Fprintf(&buf, "Center: %.4f, %.4f | Radius: %.1f km\n", res.Center.Latitude, res.Center.Longitude, *res.RadiusKm)
	}
	for _, note := range res.Notes {
		fmt.Fprintf(&buf, "Note: %s\n", sanitizeText(note))
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Events) == 0 {
		fmt.Fprintln(&buf, "No seismic events match the current filters.")
		return writeContext(ctx, w, buf.Bytes())
	}

	showDist := res.Center != nil
	if showDist {
		fmt.Fprintf(&buf, "%-12s  %-20s  %4s  %7s  %8s  %-6s  %s\n",
			"EVID", "TIME (UTC)", "MAG", "DEPTH", "DIST", "INT", "LOCATION")
	} else {
		fmt.Fprintf(&buf, "%-12s  %-20s  %4s  %7s  %-6s  %s\n",
			"EVID", "TIME (UTC)", "MAG", "DEPTH", "INT", "LOCATION")
	}

	for _, ev := range res.Events {
		if showDist {
			fmt.Fprintf(&buf, "%-12s  %-20s  %4s  %7s  %8s  %-6s  %s\n",
				truncate(sanitizeText(ev.EventID), 12),
				sanitizeText(ev.TimeUTC),
				formatMag(ev.Magnitude),
				formatDepth(ev.DepthKm),
				formatDist(ev.DistanceKm),
				truncate(fallbackDash(ev.Intensity), 6),
				sanitizeText(ev.Location),
			)
		} else {
			fmt.Fprintf(&buf, "%-12s  %-20s  %4s  %7s  %-6s  %s\n",
				truncate(sanitizeText(ev.EventID), 12),
				sanitizeText(ev.TimeUTC),
				formatMag(ev.Magnitude),
				formatDepth(ev.DepthKm),
				truncate(fallbackDash(ev.Intensity), 6),
				sanitizeText(ev.Location),
			)
		}
	}
	return writeContext(ctx, w, buf.Bytes())
}

func renderEventDetailHuman(ctx context.Context, w io.Writer, res *sismo.EventDetailResult) error {
	var buf bytes.Buffer
	ev := res.Event
	fmt.Fprintf(&buf, "Event:       %s\n", sanitizeText(ev.EventID))
	fmt.Fprintf(&buf, "Datasets:    %s\n", sanitizeText(strings.Join(res.Datasets, ", ")))
	fmt.Fprintf(&buf, "Location:    %s\n", fallbackDash(ev.Location))
	fmt.Fprintf(&buf, "Time (UTC):  %s\n", sanitizeText(ev.TimeUTC))
	if ev.TimeLocal != "" {
		fmt.Fprintf(&buf, "Time Local:  %s (%s)\n", sanitizeText(ev.TimeLocal), sanitizeText(ev.Timezone))
	}
	fmt.Fprintf(&buf, "Coordinates: %.4f, %.4f\n", ev.Latitude, ev.Longitude)
	magLine := formatMag(ev.Magnitude)
	if ev.MagnitudeType != "" {
		magLine += " " + sanitizeText(ev.MagnitudeType)
	}
	fmt.Fprintf(&buf, "Magnitude:   %s\n", magLine)
	fmt.Fprintf(&buf, "Depth:       %s\n", formatDepth(ev.DepthKm))
	if ev.Intensity != "" {
		intLine := sanitizeText(ev.Intensity)
		if ev.IntensityType != "" {
			intLine += fmt.Sprintf(" (type %s)", sanitizeText(ev.IntensityType))
		}
		fmt.Fprintf(&buf, "Intensity:   %s\n", intLine)
	}
	if ev.Zone != "" {
		fmt.Fprintf(&buf, "Zone:        %s\n", sanitizeText(ev.Zone))
	}
	if ev.SignalURL != "" {
		fmt.Fprintf(&buf, "Signal URL:  %s\n", sanitizeText(ev.SignalURL))
	}
	if ev.DetailURL != "" {
		fmt.Fprintf(&buf, "Detail URL:  %s\n", sanitizeText(ev.DetailURL))
	}
	if len(ev.QualityNotes) > 0 {
		fmt.Fprintf(&buf, "Quality:     %s\n", sanitizeText(strings.Join(ev.QualityNotes, ", ")))
	}
	for _, note := range res.Notes {
		fmt.Fprintf(&buf, "Note:        %s\n", sanitizeText(note))
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning:     %s\n", sanitizeText(warn))
	}
	fmt.Fprintf(&buf, "Source:      %s\n", sanitizeText(res.Source))
	return writeContext(ctx, w, buf.Bytes())
}

func truncate(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	if max <= 1 {
		return string(r[:max])
	}
	return string(r[:max-1]) + "…"
}
