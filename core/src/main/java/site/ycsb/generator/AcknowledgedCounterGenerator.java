/**
 * Copyright (c) 2015-2017 YCSB contributors. All rights reserved.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License. You
 * may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied. See the License for the specific language governing
 * permissions and limitations under the License. See accompanying
 * LICENSE file.
 */
package site.ycsb.generator;

import java.util.NavigableSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A {@link CounterGenerator} that only reports a counter value via
 * {@link #lastValue()} once all previous values have been acknowledged.
 *
 * <p>The previous implementation used a fixed size sliding window of
 * boolean flags to track which values had been acknowledged. That approach
 * worked well for small numbers of concurrent inserts but would throw a
 * {@link RuntimeException} if more than {@code WINDOW_SIZE} values were
 * outstanding at once. When running against large clusters millions of
 * operations can be in flight concurrently which easily exceeded that
 * limit.</p>
 *
 * <p>This implementation trades additional heap usage for correctness under
 * high concurrency. A {@link ConcurrentSkipListSet} tracks individual values
 * that have been acknowledged but cannot yet advance the contiguous
 * acknowledged sequence. When a value is acknowledged the set is updated and
 * we attempt to advance {@link #limit} as far as possible. The only bound on
 * the number of outstanding acknowledgements is available memory, allowing
 * very large tests without spurious failures.</p>
 */
public class AcknowledgedCounterGenerator extends CounterGenerator {

  private final ReentrantLock lock;
  private final NavigableSet<Long> pending;
  private volatile long limit;

  /**
   * Create a counter that starts at countstart.
   */
  public AcknowledgedCounterGenerator(long countstart) {
    super(countstart);
    this.lock = new ReentrantLock();
    this.pending = new ConcurrentSkipListSet<Long>();
    this.limit = countstart - 1;
  }

  /**
   * In this generator, the highest acknowledged counter value
   * (as opposed to the highest generated counter value).
   */
  @Override
  public Long lastValue() {
    return limit;
  }

  /**
   * Record that a generated counter value has completed.
   *
   * @param value The value to acknowledge.
   */
  public void acknowledge(long value) {
    if (value <= limit) {
      // Already accounted for; nothing to do.
      return;
    }

    pending.add(value);

    if (lock.tryLock()) {
      try {
        long next = limit + 1;
        while (pending.remove(next)) {
          limit = next;
          next++;
        }
      } finally {
        lock.unlock();
      }
    }
  }
}
