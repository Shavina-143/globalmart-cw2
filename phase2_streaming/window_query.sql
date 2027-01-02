SELECT
    category,
    System.Timestamp()                   AS WindowEnd,
    COUNT(*)                             AS EventVolume,
    AVG(CAST(metric_value AS float))     AS AvgMetricValue,
    MAX(CAST(latency_ms AS bigint))      AS MaxLatencyMs
INTO [ColdStorage]
FROM [InputStream] TIMESTAMP BY event_timestamp
GROUP BY category, TumblingWindow(second, 10)
