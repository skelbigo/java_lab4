package ua.kpi.comsys.vthreads;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public final class CompletableFutureFlightHotelAggregator implements FlightHotelAggregator, AutoCloseable {
    private final ProviderSimulator simulator;
    private final ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(
            4, Thread.ofPlatform().name("travel-timer-", 0).factory());

    public CompletableFutureFlightHotelAggregator() {
        this(ProviderSimulator.RANDOM);
    }

    CompletableFutureFlightHotelAggregator(ProviderSimulator simulator) {
        this.simulator = simulator;
        scheduler.setRemoveOnCancelPolicy(true);
    }

    @Override
    public AggregatedResult aggregateOffers(SearchQuery query) {
        CompletableFuture<AggregatedResult> result = aggregateOffersAsync(query);
        try {
            return result.get();
        } catch (InterruptedException failure) {
            result.cancel(false);
            throw AggregationSupport.interrupted(failure);
        } catch (ExecutionException failure) {
            throw AggregationSupport.aggregationFailed(failure);
        }
    }

    public CompletableFuture<AggregatedResult> aggregateOffersAsync(SearchQuery query) {
        long startNanos = System.nanoTime();
        AggregationSupport.validate(query);
        List<CompletableFuture<List<TravelOffer>>> responses = new ArrayList<>();
        try {
            for (ProviderSimulator.Provider provider : ProviderSimulator.Provider.values()) {
                responses.add(request(simulator.plan(provider, query)));
            }
        } catch (RuntimeException | Error failure) {
            responses.forEach(response -> response.cancel(false));
            throw failure;
        }

        CompletableFuture<AggregatedResult> result = CompletableFuture
                .allOf(responses.toArray(CompletableFuture<?>[]::new))
                .thenApply(ignored -> {
                    List<TravelOffer> offers = new ArrayList<>();
                    responses.forEach(response -> offers.addAll(response.join()));
                    return AggregationSupport.result(query, offers, startNanos);
                });
        result.whenComplete((ignored, failure) -> {
            if (result.isCancelled()) {
                responses.forEach(response -> response.cancel(false));
            }
        });
        return result;
    }

    private CompletableFuture<List<TravelOffer>> request(ProviderSimulator.Call call) {
        CompletableFuture<List<TravelOffer>> response = new CompletableFuture<>();
        var scheduled = scheduler.schedule(() -> {
            try {
                response.complete(call.complete());
            } catch (ProviderSimulator.ProviderTimeoutException timeout) {
                response.complete(List.of());
            } catch (RuntimeException | Error failure) {
                response.completeExceptionally(failure);
            }
        }, call.delayMs(), TimeUnit.MILLISECONDS);
        response.whenComplete((ignored, failure) -> {
            if (response.isCancelled()) {
                scheduled.cancel(false);
            }
        });
        return response;
    }

    @Override
    public void close() {
        scheduler.close();
    }
}
