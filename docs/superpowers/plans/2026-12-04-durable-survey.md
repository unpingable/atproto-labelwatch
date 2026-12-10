# Durable longitudinal survey

1. In the recent store, stage compact ordered survey receipts with accepted
   pages, failed attempts and coverage gaps. Verify crashes around acquisition
   commit and retry delivery after survey commit. Keep an explicit drain path.
2. Project receipts into a separately configured SQLite file. Carry DID
   identity across acquisition generations. Keep monthly aggregates,
   coverage brackets and interruption intervals when daily details expire.
3. Serve an ecosystem monthly timeline at /survey and add monthly evidence
   to the DID view. Document evidence semantics, capacity, backup and rollover.
4. Verify both product entry points, replay, retention and ordinary collection.
