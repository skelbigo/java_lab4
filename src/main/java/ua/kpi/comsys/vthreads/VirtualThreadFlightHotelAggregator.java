package ua.kpi.comsys.vthreads;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class VirtualThreadFlightHotelAggregator implements FlightHotelAggregator, AutoCloseable {
    private final ProviderSimulator simulator;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public VirtualThreadFlightHotelAggregator() {
        this(ProviderSimulator.RANDOM);
    }

    VirtualThreadFlightHotelAggregator(ProviderSimulator simulator) {
        this.simulator = simulator;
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
