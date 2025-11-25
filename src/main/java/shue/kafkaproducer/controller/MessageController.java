package shue.kafkaproducer.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;
import shue.kafkaproducer.dto.Message;
import shue.kafkaproducer.services.MessageProducerService;

@RestController
@RequiredArgsConstructor
public class MessageController {
    private final MessageProducerService messageProducerService;

    @PostMapping("/send/{topic}")
    public Mono<String> sendMessage(@RequestBody Message message, @PathVariable String topic) {
        return messageProducerService.send(Mono.just(message), Mono.just(topic));
    }
}
