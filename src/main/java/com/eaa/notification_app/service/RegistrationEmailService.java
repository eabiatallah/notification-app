package com.eaa.notification_app.service;

import com.eaa.notification_app.event.UserCreatedEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;
import org.springframework.util.Assert;

@Service
public class RegistrationEmailService {

    private final JavaMailSender mailSender;
    private final String sender;

    public RegistrationEmailService(JavaMailSender mailSender,
                                    @Value("${spring.mail.username}") String sender) {
        Assert.hasText(sender, "spring.mail.username must be configured as the email sender");
        this.mailSender = mailSender;
        this.sender = sender;
    }

    public void sendWelcomeEmail(UserCreatedEvent event) {
        var message = new SimpleMailMessage();
        message.setFrom(sender);
        message.setTo(event.email());
        message.setSubject("Welcome! Your registration is complete");
        message.setText("Thank you for registering. Your account has been created successfully.");
        mailSender.send(message);
    }
}
