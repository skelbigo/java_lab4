package ua.kpi.comsys.vthreads;

import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public final class PerformanceBenchmarkMain {
    private static final int WARMUP_REQUESTS = 1_000;
    private static final int MEASURED_REQUESTS = 10_000;
    private static final long SEED = 42L;
    private static final double NANOS_PER_MILLISECOND = 1_000_000.0;
    private static final double NANOS_PER_SECOND = 1_000_000_000.0;
    private static final double BYTES_PER_MIB = 1024.0 * 1024.0;
    private static final List<String> AIRPORTS = List.of("KBP", "LHR", "JFK", "CDG", "FRA",
            "AMS", "WAW", "MAD", "VIE", "FCO");

    private PerformanceBenchmarkMain() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            runAllModels();
        } else {
            Model model = Model.valueOf(args[0]);
            LocalDate firstDate = LocalDate.parse(args[1]);
            runModel(model, firstDate);
        }
    }

    private static void runAllModels() throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classPath = System.getProperty("java.class.path");
        String firstDate = LocalDate.now().plusDays(1).toString();
        System.out.printf(Locale.ROOT, "Java %s | %s %s (%s) | %d logical CPUs%n",
                System.getProperty("java.runtime.version"), System.getProperty("os.name"),
                System.getProperty("os.version"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors());
        System.out.printf(Locale.ROOT, "Warm-up: %,d | Measured: %,d | Seed: %d | Heap: -Xms128m -Xmx512m%n",
                WARMUP_REQUESTS, MEASURED_REQUESTS, SEED);

        for (Model model : Model.values()) {
            Process process = new ProcessBuilder(java, "-Xms128m", "-Xmx512m", "-cp", classPath,
                    PerformanceBenchmarkMain.class.getName(), model.name(), firstDate)
                    .inheritIO()
                    .start();
            try {
                int status = process.waitFor();
                if (status != 0) {
                    throw new IllegalStateException(model + " failed with exit code " + status);
                }
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                }
            }
        }
    }

    private static void runModel(Model model, LocalDate firstDate) throws InterruptedException, ExecutionException {
        Workload workload = createWorkload(firstDate);
        ProviderSimulator simulator = (provider, query) -> ProviderSimulator.simulate(provider, query,
                new SplittableRandom(workload.seeds().get(query) + provider.ordinal()));

        switch (model) {
            case THREAD_POOL -> {
                try (var aggregator = new ThreadPoolFlightHotelAggregator(
                        ThreadPoolFlightHotelAggregator.DEFAULT_POOL_SIZE, simulator)) {
                    measure("ThreadPoolExecutor (" + ThreadPoolFlightHotelAggregator.DEFAULT_POOL_SIZE + " workers)",
                            aggregator, workload.queries());
                }
            }
            case COMPLETABLE_FUTURE -> {
                try (var aggregator = new CompletableFutureFlightHotelAggregator(simulator)) {
                    measure("CompletableFuture", aggregator, workload.queries());
                }
            }
            case VIRTUAL_THREADS -> {
                try (var aggregator = new VirtualThreadFlightHotelAggregator(simulator)) {
                    measure("Virtual Threads", aggregator, workload.queries());
                }
            }
        }
    }

    private static Workload createWorkload(LocalDate firstDate) {
        int airportCount = AIRPORTS.size();
        int routesPerDay = airportCount * (airportCount - 1);
        SplittableRandom random = new SplittableRandom(SEED);
        List<SearchQuery> queries = new ArrayList<>();
        Map<SearchQuery, Long> seeds = new HashMap<>();

        for (int i = 0; i < WARMUP_REQUESTS + MEASURED_REQUESTS; i++) {
            int route = i % routesPerDay;
            int origin = route / (airportCount - 1);
            int offset = route % (airportCount - 1) + 1;
            int destination = (origin + offset) % airportCount;
            SearchQuery query = new SearchQuery(AIRPORTS.get(origin), AIRPORTS.get(destination),
                    firstDate.plusDays(i / routesPerDay));
            queries.add(query);
            seeds.put(query, random.nextLong());
        }
        return new Workload(queries, seeds);
    }

    private static void measure(String model, FlightHotelAggregator aggregator, List<SearchQuery> queries)
            throws InterruptedException, ExecutionException {
        System.out.printf("%n%s — warming up%n", model);
        runWave(aggregator, queries.subList(0, WARMUP_REQUESTS), false);
        System.out.println("Measuring...");
        runWave(aggregator, queries.subList(WARMUP_REQUESTS, queries.size()), true);
    }

    private static void runWave(FlightHotelAggregator aggregator, List<SearchQuery> queries, boolean measured)
            throws InterruptedException, ExecutionException {
        CountDownLatch ready = new CountDownLatch(queries.size());
        CountDownLatch start = new CountDownLatch(1);
        // Tasks read this timestamp only after the start latch publishes it.
        long[] startNanos = new long[1];
        List<Future<Observation>> requests = new ArrayList<>(queries.size());
        var threads = ManagementFactory.getThreadMXBean();

        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                for (SearchQuery query : queries) {
                    requests.add(clients.submit(() -> {
                        ready.countDown();
                        start.await();
                        int offerCount = aggregator.aggregateOffers(query).offers().size();
                        return new Observation(System.nanoTime() - startNanos[0], offerCount);
                    }));
                }
                ready.await();
                int baselineThreads = threads.getThreadCount();
                long heapBefore = usedHeapBytes();
                if (measured) {
                    threads.resetPeakThreadCount();
                }
                startNanos[0] = System.nanoTime();
                start.countDown();

                long[] latencies = new long[requests.size()];
                int offerCount = 0;
                long totalNanos = 0;
                for (int i = 0; i < requests.size(); i++) {
                    Observation observation = requests.get(i).get();
                    latencies[i] = observation.nanos();
                    totalNanos = Math.max(totalNanos, observation.nanos());
                    offerCount += observation.offerCount();
                }
                if (measured) {
                    int peakThreads = threads.getPeakThreadCount();
                    long heapAfter = usedHeapBytes();
                    printMetrics(latencies, totalNanos, offerCount, baselineThreads, peakThreads, heapBefore, heapAfter);
                }
            } finally {
                start.countDown();
                for (Future<Observation> request : requests) {
                    if (!request.isDone()) {
                        request.cancel(true);
                    }
                }
            }
        }
    }

    static double percentileMillis(long[] sortedLatencies, double percentile) {
        int rank = (int) Math.ceil(sortedLatencies.length * percentile);
        return sortedLatencies[rank - 1] / NANOS_PER_MILLISECOND;
    }

    private static void printMetrics(long[] latencies, long totalNanos, int offerCount,
                                     int baselineThreads, int peakThreads, long heapBefore, long heapAfter) {
        Arrays.sort(latencies);
        int providerCalls = latencies.length * ProviderSimulator.Provider.values().length;
        System.out.printf(Locale.ROOT, """
                Requests completed: %,d
                Total: %.2f ms | Throughput: %.2f ops/sec
                Latency: p50 %.2f ms | p95 %.2f ms | p99 %.2f ms
                Platform threads: baseline %d | peak %d
                Heap used: before %.2f MiB | after %.2f MiB
                Provider offers: %,d | Timeouts: %,d (%.2f%%)
                """,
                latencies.length, totalNanos / NANOS_PER_MILLISECOND,
                latencies.length * NANOS_PER_SECOND / totalNanos,
                percentileMillis(latencies, 0.50), percentileMillis(latencies, 0.95),
                percentileMillis(latencies, 0.99), baselineThreads, peakThreads,
                heapBefore / BYTES_PER_MIB, heapAfter / BYTES_PER_MIB,
                offerCount, providerCalls - offerCount, (providerCalls - offerCount) * 100.0 / providerCalls);
    }

    private static long usedHeapBytes() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    private enum Model {
        THREAD_POOL, COMPLETABLE_FUTURE, VIRTUAL_THREADS
    }

    private record Workload(List<SearchQuery> queries, Map<SearchQuery, Long> seeds) {
    }

    private record Observation(long nanos, int offerCount) {
    }
}
