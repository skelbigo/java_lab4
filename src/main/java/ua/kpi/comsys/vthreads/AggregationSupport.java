package ua.kpi.comsys.vthreads;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

final class AggregationSupport {
    private static final Pattern IATA = Pattern.compile("[A-Z]{3}");

    private AggregationSupport() {
    }

    static void validate(SearchQuery query) {
        if (query == null) {
            throw new IllegalArgumentException("query must be provided");
        }
        if (query.origin() == null || !IATA.matcher(query.origin()).matches()) {
            throw new IllegalArgumentException("origin must be a three-letter uppercase IATA code");
        }
        if (query.destination() == null || !IATA.matcher(query.destination()).matches()) {
            throw new IllegalArgumentException("destination must be a three-letter uppercase IATA code");
        }
        if (query.origin().equals(query.destination())) {
            throw new IllegalArgumentException("destination must differ from origin");
        }

        LocalDate today = LocalDate.now();
        if (query.date() == null || !query.date().isAfter(today) || query.date().isAfter(today.plusYears(1))) {
            throw new IllegalArgumentException("date must be after today and no later than one year from today");
        }
    }

    static AggregatedResult aggregateBlocking(SearchQuery query, ProviderSimulator simulator, ExecutorService executor) {
        long startNanos = System.nanoTime();
        validate(query);
        List<Future<List<TravelOffer>>> requests = new ArrayList<>();
        try {
            for (ProviderSimulator.Provider provider : ProviderSimulator.Provider.values()) {
                ProviderSimulator.Call call = simulator.plan(provider, query);
                requests.add(executor.submit(call::await));
            }
            List<TravelOffer> offers = new ArrayList<>();
            for (Future<List<TravelOffer>> request : requests) {
                try {
                    offers.addAll(request.get());
                } catch (ExecutionException failure) {
                    if (!(failure.getCause() instanceof ProviderSimulator.ProviderTimeoutException)) {
                        throw aggregationFailed(failure);
                    }
                }
            }
            return result(query, offers, startNanos);
        } catch (InterruptedException failure) {
            throw interrupted(failure);
        } finally {
            for (Future<List<TravelOffer>> request : requests) {
                if (!request.isDone()) {
                    request.cancel(true);
                }
            }
        }
    }

    static AggregatedResult result(SearchQuery query, List<TravelOffer> offers, long startNanos) {
        String traceId = "TRACE-FLIGHT-" + UUID.randomUUID();
        long executionTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new AggregatedResult(traceId, query, offers, executionTimeMs);
    }

    static IllegalStateException interrupted(InterruptedException failure) {
        Thread.currentThread().interrupt();
        return new IllegalStateException("Aggregation interrupted", failure);
    }

    static IllegalStateException aggregationFailed(ExecutionException failure) {
        if (failure.getCause() instanceof Error error) {
            throw error;
        }
        return new IllegalStateException("Aggregation failed", failure.getCause());
    }
}
