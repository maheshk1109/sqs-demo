package com.example.queue;

import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

import java.util.Map;

/**
 * Creates:
 *  - delivery-orders-dlq  (Dead Letter Queue)
 *  - delivery-orders      (Standard Queue, wired to DLQ after 3 receives)
 *
 * Visibility timeout = 30s (must be > Lambda/consumer processing time)
 * maxReceiveCount  = 3  (message moves to DLQ after 3 failed attempts)
 */
public class QueueSetup {

    static final Region REGION = Region.AP_SOUTHEAST_2;
    static final String QUEUE_NAME = "delivery-orders";
    static final String DLQ_NAME   = "delivery-orders-dlq";
    static final String VISIBILITY_TIMEOUT = "30";  // seconds
    static final String MAX_RECEIVE_COUNT  = "3";

    public static void main(String[] args) {
        try (SqsClient sqs = SqsClient.builder().region(REGION).build()) {
            String dlqArn = createDlq(sqs);
            String queueUrl = createMainQueue(sqs, dlqArn);
            System.out.println("DLQ ARN   : " + dlqArn);
            System.out.println("Queue URL : " + queueUrl);
        }
    }

    static String createDlq(SqsClient sqs) {
        CreateQueueResponse dlq = sqs.createQueue(r -> r
                .queueName(DLQ_NAME)
                .attributes(Map.of(
                        QueueAttributeName.VISIBILITY_TIMEOUT, VISIBILITY_TIMEOUT,
                        QueueAttributeName.MESSAGE_RETENTION_PERIOD, "1209600" // 14 days
                )));

        return sqs.getQueueAttributes(r -> r
                .queueUrl(dlq.queueUrl())
                .attributeNames(QueueAttributeName.QUEUE_ARN))
                .attributes()
                .get(QueueAttributeName.QUEUE_ARN);
    }

    static String createMainQueue(SqsClient sqs, String dlqArn) {
        String redrivePolicy = """
                {"maxReceiveCount":"%s","deadLetterTargetArn":"%s"}
                """.formatted(MAX_RECEIVE_COUNT, dlqArn).strip();

        CreateQueueResponse queue = sqs.createQueue(r -> r
                .queueName(QUEUE_NAME)
                .attributes(Map.of(
                        QueueAttributeName.VISIBILITY_TIMEOUT, VISIBILITY_TIMEOUT,
                        QueueAttributeName.REDRIVE_POLICY, redrivePolicy
                )));

        return queue.queueUrl();
    }
}
