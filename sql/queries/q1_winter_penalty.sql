-- =============================================================================
-- Q1: How much more energy does a trip use in the cold?
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q1_winter_penalty'))"
-- Reads:      dw.mv_winter_penalty (refreshed after every load)
--
-- For each powertrain and temperature band: the median trip's L/100 km and kWh/100 km,
-- and the PENALTY: how much higher than the same powertrain's mild band (10-20 °C), in %.
--
-- Design notes:
--   * The baseline is a window aggregate with a FILTER: for every row, the mild band's value
--     within the same powertrain. No self-join needed.
--   * NULLIF(..., 0) guards the division; a band with fewer than 30 trips is left out (too
--     few to compare).
-- =============================================================================

SELECT
    powertrain,
    band_name,
    trips,
    median_fuel_l_per_100km,
    ROUND(
        100 * (
            median_fuel_l_per_100km
            / NULLIF(MAX(median_fuel_l_per_100km) FILTER (WHERE temp_band_key = 4)
                OVER (PARTITION BY powertrain), 0)
            - 1
        ),
        1
    ) AS fuel_penalty_pct,
    median_kwh_per_100km,
    ROUND(
        100 * (
            median_kwh_per_100km
            / NULLIF(MAX(median_kwh_per_100km) FILTER (WHERE temp_band_key = 4)
                OVER (PARTITION BY powertrain), 0)
            - 1
        ),
        1
    ) AS energy_penalty_pct
FROM dw.mv_winter_penalty
WHERE trips >= 30
ORDER BY powertrain, temp_band_key;
