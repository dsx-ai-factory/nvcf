// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package segment

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// readDir lists the spool. A var so a test can change the spool between the
// listing and the per-file stat.
var readDir = os.ReadDir

// Scan is one listing of the spool.
type Scan struct {
	// Closed holds every segment a writer has rolled past, and every file of
	// an all-closed family. Within a prefix
	// the order is numeric index ascending, which is write order; across
	// prefixes the queues are merged oldest first, so one family's backlog
	// does not hold back the other.
	Closed []Segment
	// Active holds the highest indexed segment of each prefix that is not
	// all-closed, or every
	// file at that index when names share it. The writer may still append
	// to it, so it is never handed off or deleted.
	Active []Segment
	// Skipped counts entries that look like segments but are not usable.
	Skipped Skipped
}

// Skipped counts spool entries that were not treated as segments.
type Skipped struct {
	// OddNames counts names that start with a configured prefix and a dot
	// but do not match <prefix>.<index>.jsonl.gz with an index of at least
	// six digits that fits an int.
	OddNames int
	// NonRegular counts entries with a segment name that are not regular
	// files, such as directories and symbolic links.
	NonRegular int
}

// ValidatePrefixes rejects a prefix list that cannot be scanned safely: an
// empty list, an empty prefix or one with a path separator, a duplicate, or a
// prefix that is a dotted extension of another, such as "request-trace" and
// "request-trace.x". The anchored name pattern cannot match both families,
// but an extension still means the writer configuration is wrong.
func ValidatePrefixes(prefixes []string) error {
	if len(prefixes) == 0 {
		return errors.New("at least one segment prefix is required")
	}
	for i, prefix := range prefixes {
		if strings.TrimSpace(prefix) == "" {
			return errors.New("segment prefix must not be empty")
		}
		if strings.ContainsAny(prefix, `/\`) {
			return fmt.Errorf("segment prefix %q must not contain a path separator", prefix)
		}
		for _, other := range prefixes[:i] {
			if prefix == other {
				return fmt.Errorf("segment prefix %q is listed twice", prefix)
			}
			if strings.HasPrefix(prefix, other+".") || strings.HasPrefix(other, prefix+".") {
				return fmt.Errorf("segment prefixes %q and %q overlap", other, prefix)
			}
		}
	}
	return nil
}

// Family is one family of segment names on the spool, <Prefix>.<index>.jsonl.gz.
type Family struct {
	Prefix string
	// AllClosed marks a family whose files are complete when they appear,
	// such as side files a writer publishes whole. Every one is closed and
	// none is active, so the highest index is handed off like the rest.
	AllClosed bool
}

// Ordinary returns a family for each prefix, with the highest index active.
func Ordinary(prefixes []string) []Family {
	out := make([]Family, 0, len(prefixes))
	for _, prefix := range prefixes {
		out = append(out, Family{Prefix: prefix})
	}
	return out
}

func prefixesOf(families []Family) []string {
	out := make([]string, 0, len(families))
	for _, f := range families {
		out = append(out, f.Prefix)
	}
	return out
}

type family struct {
	Family
	pattern *regexp.Regexp
}

func compile(fams []Family) []family {
	out := make([]family, 0, len(fams))
	for _, f := range fams {
		out = append(out, family{
			Family:  f,
			pattern: regexp.MustCompile("^" + regexp.QuoteMeta(f.Prefix) + `\.(\d{6,})\.jsonl\.gz$`),
		})
	}
	return out
}

// ScanDir lists the top level of directory once and classifies segments for
// every prefix. Subdirectories are never entered.
func ScanDir(directory string, prefixes []string) (Scan, error) {
	return scanDir(directory, Ordinary(prefixes), false)
}

// ScanFamilies is ScanDir for families, where an all-closed family has no
// active segment. The prefixes of all families together must pass
// ValidatePrefixes.
func ScanFamilies(directory string, families []Family) (Scan, error) {
	return scanDir(directory, families, false)
}

// ActivePaths returns the highest indexed regular-file paths for each
// prefix, including ties. It uses directory entry types without statting
// files or sorting and merging the closed backlog. Callers must recheck
// file types when reading metadata because the listing can become stale.
func ActivePaths(directory string, prefixes []string) ([]string, error) {
	scan, err := scanDir(directory, Ordinary(prefixes), true)
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(scan.Active))
	for _, item := range scan.Active {
		paths = append(paths, item.Path)
	}
	return paths, nil
}

func scanDir(directory string, families []Family, activeOnly bool) (Scan, error) {
	if err := ValidatePrefixes(prefixesOf(families)); err != nil {
		return Scan{}, err
	}
	entries, err := readDir(directory)
	if err != nil {
		return Scan{}, fmt.Errorf("read request trace directory: %w", err)
	}
	fams := compile(families)
	byPrefix := make([][]Segment, len(fams))
	var skipped Skipped
	for _, entry := range entries {
		name := entry.Name()
		for f, fam := range fams {
			if !strings.HasPrefix(name, fam.Prefix+".") {
				continue
			}
			matches := fam.pattern.FindStringSubmatch(name)
			if matches == nil {
				skipped.OddNames++
				continue
			}
			index, err := strconv.Atoi(matches[1])
			if err != nil {
				skipped.OddNames++
				continue
			}
			if !entry.Type().IsRegular() {
				skipped.NonRegular++
				continue
			}
			if activeOnly {
				active := byPrefix[f]
				if len(active) > 0 && index < active[0].Index {
					continue
				}
				if len(active) > 0 && index > active[0].Index {
					active = active[:0]
				}
				byPrefix[f] = append(active, Segment{
					Path: filepath.Join(directory, name), Prefix: fam.Prefix, Index: index,
				})
				continue
			}
			info, err := entry.Info()
			if errors.Is(err, fs.ErrNotExist) {
				slog.Debug("request trace segment vanished during scan", "prefix", fam.Prefix, "segment", index)
				continue
			}
			if err != nil {
				return Scan{}, fmt.Errorf("stat request trace segment %q: %w", name, err)
			}
			// The listing can be stale: the file may have been replaced since,
			// for example by a symlink.
			if !info.Mode().IsRegular() {
				skipped.NonRegular++
				continue
			}
			byPrefix[f] = append(byPrefix[f], Segment{
				Path:    filepath.Join(directory, name),
				Prefix:  fam.Prefix,
				Index:   index,
				Size:    info.Size(),
				ModTime: info.ModTime(),
			})
		}
	}

	scan := Scan{Skipped: skipped}
	queues := make([][]Segment, 0, len(byPrefix))
	for f, segments := range byPrefix {
		if len(segments) == 0 {
			continue
		}
		if fams[f].AllClosed {
			if !activeOnly {
				sort.SliceStable(segments, func(i, j int) bool { return segments[i].Index < segments[j].Index })
				queues = append(queues, segments)
			}
			continue
		}
		if activeOnly {
			scan.Active = append(scan.Active, segments...)
			continue
		}
		sort.SliceStable(segments, func(i, j int) bool { return segments[i].Index < segments[j].Index })
		// Every file at the highest index is active: two names can carry the
		// same number, such as 000001 and 0000001, and neither is proven
		// closed until a higher index exists.
		first := len(segments) - 1
		for first > 0 && segments[first-1].Index == segments[first].Index {
			first--
		}
		scan.Active = append(scan.Active, segments[first:]...)
		if first > 0 {
			queues = append(queues, segments[:first])
		}
	}
	if !activeOnly {
		scan.Closed = mergeOldestFirst(queues)
	}
	return scan, nil
}

// mergeOldestFirst merges per-prefix queues by the age of each queue's head,
// keeping index order inside every queue. Ties keep prefix order.
func mergeOldestFirst(queues [][]Segment) []Segment {
	total := 0
	for _, queue := range queues {
		total += len(queue)
	}
	merged := make([]Segment, 0, total)
	for len(merged) < total {
		pick := -1
		for q, queue := range queues {
			if len(queue) == 0 {
				continue
			}
			if pick < 0 || queue[0].ModTime.Before(queues[pick][0].ModTime) {
				pick = q
			}
		}
		merged = append(merged, queues[pick][0])
		queues[pick] = queues[pick][1:]
	}
	return merged
}
