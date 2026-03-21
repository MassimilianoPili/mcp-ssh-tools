package io.github.massimilianopili.mcp.ssh;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;

@AutoConfiguration
@ConditionalOnProperty(name = "mcp.ssh.enabled", havingValue = "true")
@EnableConfigurationProperties(SshProperties.class)
@Import(SshTools.class)
public class SshToolsAutoConfiguration {
}
