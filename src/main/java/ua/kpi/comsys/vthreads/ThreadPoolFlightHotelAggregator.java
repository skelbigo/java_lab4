package ua.kpi.comsys.vthreads;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public final class ThreadPoolFlightHotelAggregator implements FlightHotelAggregator, AutoCloseable {
    static final int DEFAULT_POOL_SIZE = 100;

    private final ProviderSimulator simulator;
    private final ThreadPoolExecutor executor;

    public ThreadPoolFlightHotelAggregator() {
        this(DEFAULT_POOL_SIZE);
    }

    public ThreadPoolFlightHotelAggregator(int poolSize) {
        this(poolSize, ProviderSimulator.RANDOM);
    }

    ThreadPoolFlightHotelAggregator(int poolSize, ProviderSimulator simulator) {
        this.simulator = simulator;
        executor = new ThreadPoolExecutor(poolSize, poolSize, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), Thread.ofPlatform().name("travel-pool-", 0).factory());
    }

    @Override
    public AggregatedResult aggregateOffers(SearchQuery query) {
        return AggregationSupport.aggregateBlocking(query, simulator, executor);
    }

    @Override
    public void close() {
        executor.close();
    }
}
