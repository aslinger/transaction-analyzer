package aslinger.controller;

import com.google.common.util.concurrent.AtomicDouble;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ControlPlaneController {

  private static final Logger log = LoggerFactory.getLogger(ControlPlaneController.class);
  private final AtomicDouble fraudThreshold;

  public ControlPlaneController(AtomicDouble fraudThreshold) {
    this.fraudThreshold = fraudThreshold;
  }

  @GetMapping("/health")
  public String health() {
    return "OK";
  }

  @GetMapping("/config")
  public ResponseEntity<String> updateConfig(@RequestParam(required = false) Double threshold) {
    if (threshold == null) {
      return ResponseEntity.badRequest().body("Missing 'threshold' parameter");
    }

    double oldVal = fraudThreshold.getAndSet(threshold);
    log.info("Configuration Update: Threshold changed from {} to {}", oldVal, threshold);

    return ResponseEntity.ok("Threshold updated to " + threshold);
  }
}
