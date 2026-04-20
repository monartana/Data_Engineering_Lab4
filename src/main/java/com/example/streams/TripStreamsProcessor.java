package com.example.streams;

import com.example.model.Trip;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import java.util.List;

@Configuration
public class TripStreamsProcessor {

    @Bean
    public KStream<String, Trip> process(StreamsBuilder builder) {
        KStream<String, Trip> trips = builder.stream("input-trips", 
                Consumed.with(Serdes.String(), new org.springframework.kafka.support.serializer.JsonSerde<>(Trip.class)));

        trips.groupBy((key, value) -> value.tripDate)
             .count()
             .toStream()
             .to("daily-trip-count", Produced.with(Serdes.String(), Serdes.Long()));

        trips.groupBy((key, value) -> value.tripDate)
             .aggregate(
                () -> new Double[]{0.0, 0.0},
                (key, value, aggregate) -> {
                    aggregate[0] += value.duration;
                    aggregate[1] += 1;
                    return aggregate;
                },
                Materialized.with(Serdes.String(), new org.springframework.kafka.support.serializer.JsonSerde<>(Double[].class))
             )
             .mapValues(value -> value[0] / value[1])
             .toStream()
             .to("daily-avg-duration", Produced.with(Serdes.String(), Serdes.Double()));

        trips.map((k, v) -> KeyValue.pair(v.tripDate + ":" + v.startStation, 1L))
             .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
             .count()
             .toStream()
             .map((k, v) -> KeyValue.pair(k.split(":")[0], k.split(":")[1] + "=" + v))
             .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
             .reduce((v1, v2) -> Long.parseLong(v1.split("=")[1]) > Long.parseLong(v2.split("=")[1]) ? v1 : v2)
             .toStream()
             .to("daily-top-start-station", Produced.with(Serdes.String(), Serdes.String()));

         trips.flatMap((k, v) -> List.of(
                KeyValue.pair(v.tripDate + ":" + v.startStation, 1L),
                KeyValue.pair(v.tripDate + ":" + v.endStation, 1L)
             ))
             .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
             .count()
             .toStream()
             .map((k, v) -> KeyValue.pair(k.split(":")[0], k.split(":")[1] + "=" + v))
             .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
             .aggregate(
                () -> "",
                (key, value, agg) -> agg.contains(value.split("=")[0]) ? agg : agg + value + ";",
                Materialized.with(Serdes.String(), Serdes.String())
             )
             .toStream()
             .to("daily-top-3-stations", Produced.with(Serdes.String(), Serdes.String()));

        return trips;
    }
}
