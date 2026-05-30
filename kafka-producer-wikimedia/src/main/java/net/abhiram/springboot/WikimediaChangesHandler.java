package net.abhiram.springboot;


import com.launchdarkly.eventsource.EventHandler;
import com.launchdarkly.eventsource.MessageEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

public class WikimediaChangesHandler implements EventHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(WikimediaChangesHandler.class);
    private KafkaTemplate<String, String> template;
    private String topic;

    public WikimediaChangesHandler(KafkaTemplate<String, String> template, String topic) {
        this.template = template;
        this.topic = topic;
    }

    @Override
    public void onOpen() throws Exception {

        LOGGER.info("Successfully opened the connection");
    }

    @Override
    public void onClosed() throws Exception {

        LOGGER.info("Successfully closed the connection");
    }

    @Override
    public void onMessage(String s, MessageEvent messageEvent) throws Exception {

        LOGGER.info(String.format("Event Data -> %s", messageEvent.getData()));

        template.send(topic, messageEvent.getData());
    }

    @Override
    public void onComment(String s) throws Exception {

    }

    @Override
    public void onError(Throwable throwable) {


        LOGGER.info("Something went wrong, throwing an error");
        throwable.printStackTrace();
    }
}

