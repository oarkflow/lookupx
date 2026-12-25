package lookupx

import "context"

// prefetchCursor keeps the source on one goroutine. The caller still
// validates, indexes and checkpoints records in their original order.
type prefetchCursor struct {
	ready chan []SourceRecord
	free  chan []SourceRecord
	chunk []SourceRecord
	pos   int
	err   error
}

func prefetch(ctx context.Context, src Cursor, batchSize, fields int) *prefetchCursor {
	const maxChunk = 1024
	size := min(maxChunk, batchSize)
	// Up to one extra batch, capped to bound read-ahead for large imports.
	buffers := min(64, batchSize/size)
	c := &prefetchCursor{
		ready: make(chan []SourceRecord, buffers),
		free:  make(chan []SourceRecord, buffers),
	}
	for range buffers {
		c.free <- make([]SourceRecord, size)
	}
	go func() {
		defer close(c.ready)
		for {
			var chunk []SourceRecord
			select {
			case <-ctx.Done():
				c.err = ctx.Err()
				return
			case chunk = <-c.free:
			}
			for i := range chunk {
				if ctx.Err() != nil {
					c.err = ctx.Err()
					return
				}
				chunk[i].Reset()
				if chunk[i].Values == nil {
					chunk[i].Values = make([]SourceValue, 0, min(fields, 16))
				}
				if !src.Next(ctx, &chunk[i]) {
					if i > 0 {
						c.ready <- chunk[:i]
					}
					c.err = src.Err()
					if c.err == nil {
						c.err = ctx.Err()
					}
					return
				}
			}
			// Each buffer is owned by exactly one of the two queues,
			// the reader or the writer. Both queues fit all buffers.
			c.ready <- chunk
		}
	}()
	return c
}

func (c *prefetchCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	if c.pos == len(c.chunk) {
		if c.chunk != nil {
			c.free <- c.chunk
		}
		c.chunk = <-c.ready
		c.pos = 0
		if c.chunk == nil {
			return false
		}
	}
	// Exchange owned buffers so the reader cannot change the current row.
	*dst, c.chunk[c.pos] = c.chunk[c.pos], *dst
	c.pos++
	return true
}

// Err is called only after Next observes the closed ready channel.
func (c *prefetchCursor) Err() error { return c.err }

// The caller cancels the producer before joining it and closing the source.
func (c *prefetchCursor) Close() error {
	for range c.ready {
	}
	return nil
}
