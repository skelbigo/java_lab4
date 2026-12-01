package ua.kpi.comsys.vthreads;

import java.time.LocalDate;

public record SearchQuery(String origin, String destination, LocalDate date) {
}
