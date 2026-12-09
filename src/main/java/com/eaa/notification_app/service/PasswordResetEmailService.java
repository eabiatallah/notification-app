package com.eaa.notification_app.service;

import com.eaa.notification_app.event.PasswordResetRequestedEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;
import org.springframework.util.Assert;

@Service
public class PasswordResetEmailService {

    private final JavaMailSender mailSender;
    private final String sender;

    public PasswordResetEmailService(JavaMailSender mailSender,
                                     @Value("${spring.mail.username}") String sender) {
        Assert.hasText(sender, "spring.mail.username must be configured as the email sender");
        this.mailSender = mailSender;
        this.sender = sender;
    }

    public void sendPasswordResetEmail(PasswordResetRequestedEvent event) {
        var message = new SimpleMailMessage();
        message.setFrom(sender);
        message.setTo(event.email());
        message.setSubject("Reset your password");
        message.setText("We received a request to reset your password. Use the token below to reset it:\n\n"
                + event.rawToken()
                + "\n\nIf you did not request this, you can safely ignore this email.");
        mailSender.send(message);
    }
}

