package net.abhiram.springboot.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class AppConfig {

    @Value("${application.streamingUrl}")
    private String STREAMING_URL;

    public String getSTREAMING_URL() {
        return STREAMING_URL;
    }
}
