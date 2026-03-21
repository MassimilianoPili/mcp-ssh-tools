package io.github.massimilianopili.mcp.ssh;

import io.github.massimilianopili.ai.reactive.annotation.ReactiveTool;
import org.apache.sshd.client.SshClient;
import org.apache.sshd.client.channel.ChannelExec;
import org.apache.sshd.client.session.ClientSession;
import org.apache.sshd.client.keyverifier.AcceptAllServerKeyVerifier;
import org.apache.sshd.sftp.client.SftpClient;
import org.apache.sshd.sftp.client.SftpClientFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Service
@ConditionalOnProperty(name = "mcp.ssh.enabled", havingValue = "true")
public class SshTools {

    private static final Logger log = LoggerFactory.getLogger(SshTools.class);
    private final SshProperties props;

    public SshTools(SshProperties props) {
        this.props = props;
    }

    @ReactiveTool(name = "ssh_exec",
          description = "Executes a command on a remote host via SSH. Returns stdout, stderr, and exit code.",
          timeoutMs = 120000)
    public Mono<Map<String, Object>> exec(
            @ToolParam(description = "Remote hostname or IP") String host,
            @ToolParam(description = "Command to execute") String command,
            @ToolParam(description = "SSH username (default: from config)", required = false) String user,
            @ToolParam(description = "SSH port (default: 22)", required = false) Integer port,
            @ToolParam(description = "Path to private key file (default: from config)", required = false) String keyPath,
            @ToolParam(description = "Timeout in seconds (default: from config)", required = false) Integer timeout) {
        return Mono.fromCallable(() -> {
            validateHost(host);
            validateCommand(command);

            String sshUser = (user != null) ? user : props.getDefaultUser();
            int sshPort = (port != null && port > 0) ? port : props.getDefaultPort();
            String key = (keyPath != null) ? keyPath : props.getDefaultKeyPath();
            int timeoutSec = (timeout != null && timeout > 0) ? Math.min(timeout, 300) : props.getTimeoutSeconds();

            if (sshUser == null || sshUser.isBlank()) {
                return errorMap("SSH user is required (set mcp.ssh.default-user or pass 'user' parameter)");
            }

            try (SshClient client = SshClient.setUpDefaultClient()) {
                if (!props.isStrictHostKeyChecking()) {
                    client.setServerKeyVerifier(AcceptAllServerKeyVerifier.INSTANCE);
                }
                client.start();

                try (ClientSession session = client.connect(sshUser, host, sshPort)
                        .verify(timeoutSec, TimeUnit.SECONDS).getSession()) {

                    if (key != null && !key.isBlank()) {
                        loadKey(session, key);
                    }
                    session.auth().verify(timeoutSec, TimeUnit.SECONDS);

                    try (ChannelExec channel = session.createExecChannel(command)) {
                        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
                        ByteArrayOutputStream stderr = new ByteArrayOutputStream();
                        channel.setOut(stdout);
                        channel.setErr(stderr);

                        channel.open().verify(timeoutSec, TimeUnit.SECONDS);
                        channel.waitFor(
                                EnumSet.of(org.apache.sshd.client.channel.ClientChannelEvent.CLOSED),
                                TimeUnit.SECONDS.toMillis(timeoutSec));

                        String out = truncate(stdout.toString(StandardCharsets.UTF_8));
                        String err = truncate(stderr.toString(StandardCharsets.UTF_8));

                        Map<String, Object> result = new LinkedHashMap<>();
                        result.put("host", host);
                        result.put("command", command);
                        result.put("exitCode", channel.getExitStatus());
                        result.put("stdout", out);
                        if (!err.isBlank()) result.put("stderr", err);
                        return result;
                    }
                }
            }
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> Mono.just(errorMap("SSH exec failed: " + e.getMessage())));
    }

    @ReactiveTool(name = "ssh_sftp_list",
          description = "Lists files in a remote directory via SFTP.",
          timeoutMs = 60000)
    public Mono<Map<String, Object>> sftpList(
            @ToolParam(description = "Remote hostname or IP") String host,
            @ToolParam(description = "Remote directory path") String remotePath,
            @ToolParam(description = "SSH username", required = false) String user,
            @ToolParam(description = "SSH port", required = false) Integer port,
            @ToolParam(description = "Path to private key", required = false) String keyPath) {
        return Mono.fromCallable(() -> {
            validateHost(host);

            String sshUser = (user != null) ? user : props.getDefaultUser();
            int sshPort = (port != null && port > 0) ? port : props.getDefaultPort();
            String key = (keyPath != null) ? keyPath : props.getDefaultKeyPath();
            int timeoutSec = props.getTimeoutSeconds();

            try (SshClient client = SshClient.setUpDefaultClient()) {
                if (!props.isStrictHostKeyChecking()) {
                    client.setServerKeyVerifier(AcceptAllServerKeyVerifier.INSTANCE);
                }
                client.start();

                try (ClientSession session = client.connect(sshUser, host, sshPort)
                        .verify(timeoutSec, TimeUnit.SECONDS).getSession()) {

                    if (key != null) loadKey(session, key);
                    session.auth().verify(timeoutSec, TimeUnit.SECONDS);

                    try (SftpClient sftp = SftpClientFactory.instance().createSftpClient(session)) {
                        List<Map<String, Object>> files = new ArrayList<>();
                        for (SftpClient.DirEntry entry : sftp.readDir(remotePath)) {
                            String name = entry.getFilename();
                            if (".".equals(name) || "..".equals(name)) continue;
                            Map<String, Object> f = new LinkedHashMap<>();
                            f.put("name", name);
                            SftpClient.Attributes attrs = entry.getAttributes();
                            f.put("size", attrs.getSize());
                            f.put("directory", attrs.isDirectory());
                            f.put("permissions", String.format("%o", attrs.getPermissions()));
                            files.add(f);
                        }

                        Map<String, Object> result = new LinkedHashMap<>();
                        result.put("host", host);
                        result.put("path", remotePath);
                        result.put("fileCount", files.size());
                        result.put("files", files);
                        return result;
                    }
                }
            }
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> Mono.just(errorMap("SFTP list failed: " + e.getMessage())));
    }

    @ReactiveTool(name = "ssh_sftp_read",
          description = "Reads a remote file content via SFTP (text files only, max 1MB).",
          timeoutMs = 60000)
    public Mono<Map<String, Object>> sftpRead(
            @ToolParam(description = "Remote hostname or IP") String host,
            @ToolParam(description = "Remote file path") String remotePath,
            @ToolParam(description = "SSH username", required = false) String user,
            @ToolParam(description = "SSH port", required = false) Integer port,
            @ToolParam(description = "Path to private key", required = false) String keyPath) {
        return Mono.fromCallable(() -> {
            validateHost(host);

            String sshUser = (user != null) ? user : props.getDefaultUser();
            int sshPort = (port != null && port > 0) ? port : props.getDefaultPort();
            String key = (keyPath != null) ? keyPath : props.getDefaultKeyPath();
            int timeoutSec = props.getTimeoutSeconds();

            try (SshClient client = SshClient.setUpDefaultClient()) {
                if (!props.isStrictHostKeyChecking()) {
                    client.setServerKeyVerifier(AcceptAllServerKeyVerifier.INSTANCE);
                }
                client.start();

                try (ClientSession session = client.connect(sshUser, host, sshPort)
                        .verify(timeoutSec, TimeUnit.SECONDS).getSession()) {

                    if (key != null) loadKey(session, key);
                    session.auth().verify(timeoutSec, TimeUnit.SECONDS);

                    try (SftpClient sftp = SftpClientFactory.instance().createSftpClient(session)) {
                        SftpClient.Attributes attrs = sftp.stat(remotePath);
                        if (attrs.getSize() > props.getMaxOutputSize()) {
                            return errorMap("File too large: " + attrs.getSize() + " bytes");
                        }

                        ByteArrayOutputStream baos = new ByteArrayOutputStream();
                        try (InputStream is = sftp.read(remotePath)) {
                            is.transferTo(baos);
                        }

                        String content = truncate(baos.toString(StandardCharsets.UTF_8));
                        Map<String, Object> result = new LinkedHashMap<>();
                        result.put("host", host);
                        result.put("path", remotePath);
                        result.put("size", attrs.getSize());
                        result.put("content", content);
                        return result;
                    }
                }
            }
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> Mono.just(errorMap("SFTP read failed: " + e.getMessage())));
    }

    // --- helpers ---

    private void validateHost(String host) {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Host is required");
        }
        if (!props.getAllowedHosts().isEmpty() && !props.getAllowedHosts().contains(host)) {
            throw new IllegalArgumentException("Host not in allowlist: " + host);
        }
    }

    private void validateCommand(String command) {
        if (command == null || command.isBlank()) {
            throw new IllegalArgumentException("Command is required");
        }
        String lower = command.toLowerCase();
        for (String blocked : props.getBlockedCommands()) {
            if (lower.contains(blocked.toLowerCase())) {
                throw new IllegalArgumentException("Command blocked by policy: contains '" + blocked + "'");
            }
        }
    }

    private void loadKey(ClientSession session, String keyPath) throws Exception {
        Path path = Path.of(keyPath);
        if (!Files.exists(path)) {
            throw new FileNotFoundException("Key file not found: " + keyPath);
        }
        org.apache.sshd.common.config.keys.loader.KeyPairResourceLoader loader =
                org.apache.sshd.common.config.keys.FilePasswordProvider.of(null) != null ?
                        org.apache.sshd.common.util.security.SecurityUtils.getKeyPairResourceParser() : null;
        if (loader != null) {
            Collection<KeyPair> keys = loader.loadKeyPairs(null, path, null);
            for (KeyPair kp : keys) {
                session.addPublicKeyIdentity(kp);
            }
        }
    }

    private String truncate(String s) {
        if (s.length() > props.getMaxOutputSize()) {
            return s.substring(0, props.getMaxOutputSize()) + "\n[truncated at " + props.getMaxOutputSize() + " chars]";
        }
        return s;
    }

    private Map<String, Object> errorMap(String message) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("error", message);
        return m;
    }
}
