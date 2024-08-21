### Understanding the code. CDC Lib Process Flow
- `ConnectorsBootstrapper`:
  <br /><br />
  The first step is registration of the connector configurations on a connector instance. This is to inform connector of what databases and tables we intend to stream change updates. If registration fails (for any reason except already existing connector config), the system throws an exception and the application is prevented from starting up.
  The library composes an API call to the connector instance: Check the `installConnector` method in ConnectorsBootstrapper class.

  The `ConnectorsBootstrapper` class is responsible for POSTing all the connectors (source and sink) on the connector instance. If any POST request fails, the application startup is halted with the exception clearly displayed.
  By default, the `ConnectorsBootstrapper` also sets up the consumers for the CDC change event topics and the DLQ topics for handling failures..


```
private void createConsumer(Consumer consumer, String... topics) throws Exception {
    log.debug("Creating consumer for topic: {}", String.join(", ", topics));

    MethodKafkaListenerEndpoint<String, String> endpoint = new MethodKafkaListenerEndpoint<>();

    endpoint.setId(UUID.randomUUID().toString());
    endpoint.setGroupId(groupId);
    endpoint.setBean(consumer);
    endpoint.setTopics(topics);
    endpoint.setMessageHandlerMethodFactory(new DefaultMessageHandlerMethodFactory());
    endpoint.setMethod(consumer.getClass().getMethod("consume", ConsumerRecord.class));

    Properties consumerProperties = new Properties();
    consumerProperties.putAll(kafkaProperties.buildConsumerProperties());
    endpoint.setConsumerProperties(consumerProperties);

    registry.registerListenerContainer(endpoint, cdcKafkaListenerContainerFactory, true);
}

```

This step is only necessary if you intend to consume these change events yourself in your application. If you don't intend to consume change events, for example if you're syncing from a data source to a sink, then you can disable consumer creation by setting property: `disableDefaultConsumer: true` on the connector config.

After successful registration, by default, the Bootstrapper creates Kafka Consumer for the CDC events and DLQ messages.
1. create consumer will be called with an instance of `CdcConsumer` and the topic to listen to for change events. This value will correspond to the topic we're expecting connector to stream those changes.
2. create consumer is also called with an instance of `CdcDlqConsumer`, passing in the dlq topic for the CDC events.

<br /><br />

- `CdcProcessorDelegate`:
  <br /><br />
  A CdcProcessorDelegate does the work of actually processing the change event payload. Annotated ChangeConsumers are eventually created as CdcProcessorDelegates (more on this later). CdcProcessorDelegate has the following interface.

```
public interface CdcProcessorDelegate {

    ....

    String sourceId();

    ChangeType type();

    boolean supports(Payload payload);

    OperationStatus query(String reference, Payload payload);

    OperationStatus process(String reference, Payload payload);

}

```

Let's run through each of them:
1. `sourceId`: represents a distinct source for change events. Typically, this will be a string of the format "{database_name}.{table_name}".
2. `type`: an enum value which represents the type of change event. There are 3 change types: CREATE, UPDATE, DELETE.
3. `supports`: the supports method accepts a payload and returns a boolean indicating whether the delegate can process the payload. Within the supports method, the delegate can implement logic referencing the payload argument to return true or false if it can process it.
4. `query`: query is a method that will be called to query the delegate with a change event payload and reference. The reference is usually a hash of the payload contents and is guaranteed to be unique for different payloads. The delegate must respond with an OperationStatus signifying if it has handled the payload. The OperationStatus has 5 possible values:

<br /><br />

```
PENDING("Pending"), // message processing has not been attempted

IN_PROGRESS("In Progress"), // message processing is currently ongoing

SUCCESSFUL("Successful"), // message processing was successful

FAILED("Failed"), // message processing failed

INVALID("Invalid"); // message is invalid and cannot be processed

```

If query method returns `PENDING` or `FAILED`, then the process method of the delegate will be called next..

5. `process`: this is the method that is called to process the change event payload. The delegate must respond with an `OperationStatus` signifying if it has handled the payload. If the process method returns anything asides a final status (`SUCCESSFUL` | `INVALID`), the payload will be written to DLQ.

<br /><br />

- `CdcProcessorDelegateContainer`:
  <br /><br />
  The `CdcProcessorDelegateContainer` contains all the registered delegates. The container also serves as an aggregator, exposing 'supports', 'query' and 'process' methods that cycle through the registered delegates and target the delegate which supports the payload. While querying and processing, exactly one delegate must support the payload. If no delegate or multiple supporting delegates are found, it results in an error.
  <br /><br />
- `CdcBeanProcessor`:
  <br /><br />
  This component is a Spring BeanPostProcessor that handles registration of all annotated Change Consumers on the `CdcProcessorDelegateContainer`. Hence is only interested in classes annotated with `@ChangeConsumer`.


```
@Override
public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
    try {
        if (hasChangeConsumer(bean)) {
            log.debug("Encountered Bean with actions: {}", beanName);
            registerConsumer(bean);
        }

        return bean;
    }
    catch (Exception e) {
        throw new RuntimeException(e);
    }
}


private boolean hasChangeConsumer(Object bean) {
    ChangeConsumer consumer = bean.getClass().getAnnotation(ChangeConsumer.class);
    return consumer != null;
}
```

This class handles validation of the ChangeConsumers, ensuring that the query and process methods are present and of the right signature.

```
private void registerConsumer(Object bean) throws Exception {
    ChangeConsumer consumer = bean.getClass().getAnnotation(ChangeConsumer.class);
    Class<?> beanClass = bean.getClass();

    try {
        Method queryMethod = beanClass.getMethod(ChangeConsumer.QUERY_METHOD_NAME, String.class, Payload.class);
        Method processMethod = beanClass.getMethod(ChangeConsumer.PROCESS_METHOD_NAME, String.class, Payload.class);

        validateMethodReturnType(queryMethod, processMethod);
        doRegistration(consumer, bean, queryMethod, processMethod);
    }
    catch (NoSuchMethodException ex) {
        throw new IllegalStateException(
            String.format(
                "Consumer {%s} must have a query and process method. Supported signatures: %n" +
                "- OperationStatus query(String reference, Payload payload) %n" +
                "- OperationStatus process(String reference, Payload payload)%n%n",
                beanClass.getName()
            )
        );
    }
}

```

The doRegistration method creates an anonymous implementation of the CdcProcessorDelegate and registers it on the CdcProcessorDelegateContainer.

- `CdcKafkaProducerConfig` and `CdcKafkaConsumerConfig`:
  <br /><br />
  both configs handle the CDC producer and consumer configurations for Kafka. These configurations use the `spring.kafka` prefixed configurations declared in application properties. explicitly setting the key and value serializers to StringSerializer. Also optional SASL configurations are included for SSL support.


```
Map<String, Object> props = kafkaProperties.buildConsumerProperties();
props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

cdcSaslConfiguration.configureSasl(props);

return props;
```

In the `KafkaListenerContainerFactory` bean, the  `CdcKafkaConsumerConfig` sets the error handler to a `DefaultErrorHandler` type, with back-off currently hardcoded to `FixedBackOff` (..to be made configurable soon).

```
public DefaultErrorHandler errorHandler() {
    DLQPublisher[] recoverer = new DLQPublisher[1];

    DefaultErrorHandler errorHandler = new DefaultErrorHandler(
        recoverer[0] = publishingRecoverer(),
        new FixedBackOff(0L, 0L)
    ); // TODO: Back-Off should be configurable

    errorHandler.setRetryListeners(
        (record, ex, deliveryAttempt) -> {
            log.error(
                String.format(
                    "Failed Record in Retry Listener. Exception : %s, deliveryAttempt: %s",
                    ex.getMessage(), deliveryAttempt
                ), ex
            );
            recoverer[0].accept(record, ex);
        }
    );

    return errorHandler;
}

```

This means as soon as errors are encountered, it's dropped back in the DLQ using the recoverer's accept method. the recoverer is initialized with a DLQPublisher. Check the publishingRecoverer method call. The recoverer is built with a dlqProducerRecordFactory which does the actual work of creating the producer record to be dropped back in the DL Queue.

- DLQ : By default, the error handler will write failed messages back to the DLQ topic. The dlq topic name is decided by a CdcDlqPrefixHandler. This prefix handler, appends a prefix to the original CDC topic name. The method called is  addDLQPrefix . Current implementation returns a string of the format dlq.{group-id}.{topic_name}.


- Change Consumer Samples:
  The Change Consumers are processors that are targeted after a message is successfully read from Kafka. Change Consumers are created using the `@ChangeConsumer` annotation. Here's an example usage:

```
@ChangeConsumer(sourceId = "database.user", changeType = ChangeType.CREATE)
```

The `ChangeConsumer` annotation is annotated with `@Component`. So change consumers are legit spring components that will be class-path scanned.
```
@Component
@Target({ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface ChangeConsumer {

    ...

    String sourceId();

    ChangeType changeType();

    ...

}

```


ChangeConsumer annotation declares sourceId and changeType parameters. The sourceId should be of the format `{database_name}.{table_name}`; changeType can be either `CREATE`, or `UPDATE` or `DELETE`. Depending on the type of change event from the sourceId which the consumer wishes to consume.

ChangeConsumers must also declare query and process methods. Here's a sample consumer:

```
@Slf4j
@RequiredArgsConstructor
@ChangeConsumer(sourceId = "database.user", changeType = ChangeType.CREATE)
public class CreateUserChangeProcessor {


    private final DataCaptureMap dataCaptureMap;


    public OperationStatus query(String reference, Payload payload) {
        ... // implement query logic
        return OperationStatus.pending();
    }


    public OperationStatus process(String reference, Payload payload) {
        ... // do processing
        return OperationStatus.success();
    }


}

```


<br />

### Scalability
Scalability is a very important concern given the amount of processing our systems must support regularly. Kafka achieves scalability with concepts like partitions, batching polling, consumer groups, parallel processing etc. CDC-lib currently has leverages for partitioning and consumer groups. You can configure the number of partitions that will be used to create the topics for CDC events. Currently, this value is not configurable per topic. Use the config: `queue.config.topics.partitions` to set the number of partitions for CDC topics. Use the config: `queue.config.topics.replication` to set the replication factor for the CDC topic.

Bear in mind, to reap the full benefits of partitioning, you'll need to have at least n consumer instances for the topic in the consumer group. Where n is the number of partitions. If n is greater than one, then you loose ordering of database events, since data will arrive at different partitions which will be handled in different consumers.

Be sure to configure the default consumer group id using property: `queue.config.consumers.default-group-id`. This value should be unique per service. So multiple instances of the same service will be in the same consumer group. You can scale your consumers to read off the CDC topics.


