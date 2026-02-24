# Theme 4: Hardware Physics - Executor Tuning

## Overview
How you slice your hardware matters.
- **Fat Executors**: Few executors, many cores/RAM (e.g., 1 Exec, 16 Cores, 64GB).
- **Thin Executors**: Many executors, few cores (e.g., 16 Execs, 1 Core, 4GB).

## Scenarios
We run the same CPU+Shuffle intensive job on:
1. **Fat Scenario**: 1 Executor, 4 Cores, 3GB RAM.
2. **Thin Scenario**: 4 Executors, 1 Core, 512MB RAM each.

## Production Nuances & Pro-Tips

### 1. The JVM Overhead (Why Thin loses)
**Nuance**: Every Executor is a Java Virtual Machine (JVM).
- **Memory**: A JVM has overhead (Classloaders, JIT, Internal Objects). 4 JVMs = 4x Overhead.
- **Broadcasts**: If you broadcast a 100MB table, the Fat Executor stores 1 copy. The Thin Cluster stores 4 copies (400MB total).

### 2. Thread Contention (Why Fat *might* lose)
**Nuance**: If you have 64 cores in one Executor, you might have HDFS throughput contention or heavy Garbage Collection (GC) pauses that freeze everyone.
- **Tip**: The industry "Sweet Spot" is usually **5 Cores** per Executor.

### 3. Shuffle Service Costs
**Nuance**: Thin Executors create more network connections. In our experiment, Thin was ~23% slower because shuffling data between 4 distinct containers is costlier than moving data within one container's memory space.

---
**Run It**: `Manage Script > Theme 4` (Select Fat then Thin).
**Check UI**: Compare `Executor Computing Time` vs `Shuffle Read Time` in the Stages tab.
