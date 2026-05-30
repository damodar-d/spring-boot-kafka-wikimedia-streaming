package net.abhiram.springboot;

import com.launchdarkly.eventsource.EventHandler;
import com.launchdarkly.eventsource.EventSource;
import net.abhiram.springboot.config.AppConfig;
import okhttp3.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
public class WikimediaChangesProducer {

    private static final Logger LOGGER = LoggerFactory.getLogger(WikimediaChangesProducer.class);

    private KafkaTemplate<String,String> template;

    @Autowired
    public WikimediaChangesProducer(KafkaTemplate<String, String> template) {
        this.template = template;
    }

    public void sendMessage() throws InterruptedException {

        String topic = "wikimedia_recent_change";

        //To real time stream data from wikimedia, we use event source
        Map<String, String> h = new HashMap<>();
        h.put(
                "User-Agent",
                "KafkaWikiConsumer/1.0 (sample@gmail.com)"
        );

        Headers headers = Headers.of(h);

        EventHandler handler = new WikimediaChangesHandler(template, topic);

        AppConfig appConfig = new AppConfig();


        EventSource.Builder builder = new EventSource.Builder(handler, URI.create(appConfig.getSTREAMING_URL()));

        EventSource eventSource = builder
                .headers(headers)
                .build();


        eventSource.start();
       //TimeUnit.MINUTES.sleep(10);

    }
}
