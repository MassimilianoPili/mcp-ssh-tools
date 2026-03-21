package io.github.massimilianopili.mcp.ssh;

import org.springframework.boot.context.properties.ConfigurationProperties;
import java.util.List;

@ConfigurationProperties(prefix = "mcp.ssh")
public class SshProperties {

    private boolean enabled = false;
    private int timeoutSeconds = 30;
    private int maxOutputSize = 1024 * 1024; // 1 MB
    private String defaultKeyPath;
    private String defaultUser;
    private int defaultPort = 22;
    private List<String> allowedHosts = List.of();
    private List<String> blockedCommands = List.of("mkfs", "dd if=");
    private boolean strictHostKeyChecking = false;

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public int getTimeoutSeconds() { return timeoutSeconds; }
    public void setTimeoutSeconds(int timeoutSeconds) { this.timeoutSeconds = timeoutSeconds; }

    public int getMaxOutputSize() { return maxOutputSize; }
    public void setMaxOutputSize(int maxOutputSize) { this.maxOutputSize = maxOutputSize; }

    public String getDefaultKeyPath() { return defaultKeyPath; }
    public void setDefaultKeyPath(String defaultKeyPath) { this.defaultKeyPath = defaultKeyPath; }

    public String getDefaultUser() { return defaultUser; }
    public void setDefaultUser(String defaultUser) { this.defaultUser = defaultUser; }

    public int getDefaultPort() { return defaultPort; }
    public void setDefaultPort(int defaultPort) { this.defaultPort = defaultPort; }

    public List<String> getAllowedHosts() { return allowedHosts; }
    public void setAllowedHosts(List<String> allowedHosts) { this.allowedHosts = allowedHosts; }

    public List<String> getBlockedCommands() { return blockedCommands; }
    public void setBlockedCommands(List<String> blockedCommands) { this.blockedCommands = blockedCommands; }

    public boolean isStrictHostKeyChecking() { return strictHostKeyChecking; }
    public void setStrictHostKeyChecking(boolean strictHostKeyChecking) { this.strictHostKeyChecking = strictHostKeyChecking; }
}
