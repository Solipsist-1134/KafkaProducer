package shue.kafkaproducer.services;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import shue.kafkaproducer.dto.Message;

@Service
@RequiredArgsConstructor
public class MessageProducerService {
    private final ReactiveKafkaProducerTemplate<String, Message> kafkaConsumer;

    public Mono<String> send(Mono<Message> message, Mono<String> topic) {

        return message.zipWith(topic)
                .flatMap(tuple -> {
                    return kafkaConsumer.send(tuple.getT2(), tuple.getT1());
                })
                .doOnError(x -> {
                    System.out.println("Error sending message: " + x.getMessage());
                })
                .thenReturn("success");
    }

}
