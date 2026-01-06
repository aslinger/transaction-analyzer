package aslinger.controller;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.google.common.util.concurrent.AtomicDouble;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(ControlPlaneController.class)
class ControlPlaneControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private AtomicDouble fraudThreshold;

    @Test
    void testHealthEndpoint() throws Exception {
        mockMvc.perform(get("/health"))
                .andExpect(status().isOk())
                .andExpect(content().string("OK"));
    }

    @Test
    void testConfigUpdate_Success() throws Exception {
        mockMvc.perform(get("/config?threshold=5000.0"))
                .andExpect(status().isOk())
                .andExpect(content().string("Config Updated"));

        // Verify the AtomicDouble was actually changed
        assert fraudThreshold.get() == 5000.0;
    }

    @Test
    void testConfigUpdate_MissingParam() throws Exception {
        mockMvc.perform(get("/config"))
                .andExpect(status().isBadRequest())
                .andExpect(content().string("Missing Param"));
    }

    // Create a local test config so we don't load the whole AppConfig
    @TestConfiguration
    static class TestConfig {
        @Bean
        public AtomicDouble fraudThreshold() {
            return new AtomicDouble(8000.0);
        }
    }
}