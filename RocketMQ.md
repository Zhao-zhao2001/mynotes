# 快速实战及核心概念

## MQ简介

MQ的作用主要体现在以下三个方面：

- `异步`：

  ![image-20250824153738569](./assets/image-20250824153738569.png)

- `解耦`：

  ![image-20250824153801239](./assets/image-20250824153801239.png)

- `削峰`：

  ![image-20250824153939309](./assets/image-20250824153939309.png)

## 分布式集群

![image-20250824165114218](./assets/image-20250824165114218.png)

该集群中，当master节点挂掉后，slave节点并不会自动去晋升为master节点。

## Dledger集群

![image-20250824211943062](./assets/image-20250824211943062.png)

在Diedgr集群中，就不再单独指定各个broker的服务，而是由这些broker服务自行进行选举，产生一个Leader角色的服务，响应客户端的各种请求。而其他的broker服务，就作为Folower角色，负责对Leader上的数据进行备份。当然，Folower所要负责的事情，比主从架构中的SLAVE角色会要复杂一点，因为这种节点选举是在后端不断进行的，他们需要随时做好升级成Leader的准备。
Dledgr集群的选举是通过Rat协议进行的，Rat协议是一种多数同意机制，也就是每次选举需要有集群中超过半数的节点晚认，才能形成整个集群的共同决定，同时，**这也惠味着在Dldger集群中，只要有超过半数的节点能够正常工作，那么整个集群就能正常工作。**因此，在部署Dledger集群时，通常都是部需奇数台服务，这样可以让集群的容错性达到最大。

![image-20250824212310850](./assets/image-20250824212310850.png)

## 运行架构

![image-20250824213419322](./assets/image-20250824213419322.png)

![image-20250824213554804](./assets/image-20250824213554804.png)

![image-20250824214034576](./assets/image-20250824214034576.png)

# RocketMQ核心编程模型

## 客户端消息确认机制

producer往broker发送消息的方式：

- 单向发送：`void sendOneWay()`无返回值，可能会丢失消息。

- 同步发送：`SendResult send()`会产生阻塞，影响性能。

  ![image-20250824220723598](./assets/image-20250824220723598.png)

- 异步发送：`send(msg, new SendCallback())`重写onSuccess和onException方法。

---

> broker如何知道consumer是否消费成功？

![image-20250824220840611](./assets/image-20250824220840611.png)

> 如何控制消费者的进度？

![image-20250824221232195](./assets/image-20250824221232195.png)

## 广播模式详解

广播模式和集群模式是RockeMQ的消费者端处理消息最基本的两种模式，集群模式下，一个消息，只会被一个消费者组中的多个消费者实例共同处理一次（**会被某一个实例进行处理**）。广播模式下，一个消息，则会推送给所有消费者实例处理，不再关心消费者组（**所有消费者都会收到**）。

![image-20250824221911464](./assets/image-20250824221911464.png)

```java
consumer.setMessageModel(MessageModel.BROADCASTING);
```

![image-20250824223114003](./assets/image-20250824223114003.png)

对于广播消息，消费者组中的消费者实例处理后，服务端维护的消费者位点并不会被更新，而是由客户端本地进行维护。

如果客户端本地存在该文件，则会将该文件带给服务端进行处理；如果没有该文件，则会从最后一条消息进行消费。

## 消息过滤机制

**应用场景：**同一个Topic下有多种不同的消息，消费者只希望关注某一类消息。

![image-20250824224431961](./assets/image-20250824224431961.png)

- 方式一：简单过滤

![image-20250824224552585](./assets/image-20250824224552585.png)

第二个参数可以定制Tag。

- 方式二：SQL过滤

![image-20250824224958612](./assets/image-20250824224958612.png)

![image-20250824224914861](./assets/image-20250824224914861.png)

![image-20250824225652586](./assets/image-20250824225652586.png)

## 顺序消息机制

应用场景:每一个订单有从下单、锁库存、支付、下物流等几个业务步骤。每个业务步骤都由一个消息生产者通知给下游服务。如何保证对每个订单的业务处理顺序不乱?

**Producer：**

```java
DefaultMQProducer producer = new DefaultMQProducer("please_rename_unique_group_name");
            producer.start();

            String[] tags = new String[] {"TagA", "TagB", "TagC", "TagD", "TagE"};
            for (int i = 0; i < 100; i++) {
                int orderId = i % 10;
                Message msg =
                    new Message("TopicTestjjj", tags[i % tags.length], "KEY" + i,
                        ("Hello RocketMQ " + i).getBytes(RemotingHelper.DEFAULT_CHARSET));
                SendResult sendResult = producer.send(msg, new MessageQueueSelector() {
                    @Override
                    public MessageQueue select(List<MessageQueue> mqs, Message msg, Object arg) {
                        Integer id = (Integer) arg;
                        int index = id % mqs.size();
                        return mqs.get(index);
                    }
                }, orderId);

                System.out.printf("%s%n", sendResult);
            }

            producer.shutdown();
```

**Consumer:**

```java
DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("please_rename_unique_group_name_3");

        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);

        consumer.subscribe("TopicTest", "TagA || TagC || TagD");

        consumer.registerMessageListener(new MessageListenerOrderly() {
            AtomicLong consumeTimes = new AtomicLong(0);

            @Override
            public ConsumeOrderlyStatus consumeMessage(List<MessageExt> msgs, ConsumeOrderlyContext context) {
                context.setAutoCommit(true);
                System.out.printf("%s Receive New Messages: %s %n", Thread.currentThread().getName(), msgs);
                this.consumeTimes.incrementAndGet();
                if ((this.consumeTimes.get() % 2) == 0) {
                    return ConsumeOrderlyStatus.SUCCESS;
                } else if ((this.consumeTimes.get() % 5) == 0) {
                    context.setSuspendCurrentQueueTimeMillis(3000);
                    return ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT;
                }

                return ConsumeOrderlyStatus.SUCCESS;
            }
        });

        consumer.start();
        System.out.printf("Consumer Started.%n");
```

![image-20250824230900516](./assets/image-20250824230900516.png)

![image-20250824231315610](./assets/image-20250824231315610.png)

## 延迟消息

延迟消息发送是指消息发送到Apache RocketMQ后，并不期望立马投递这条消息，而是延迟一定时间后才投递到Consumer进行消费。

实现机制：

- 指定固定的延迟级别

  ![image-20250824232027111](./assets/image-20250824232027111.png)

  ![image-20250824232149029](./assets/image-20250824232149029.png)

- 指定消息发送时间

  ![image-20250824232046343](./assets/image-20250824232046343.png)

## 批量消息

生产者要发送的消息比较多时，可以将多条消息合并成一个批量消息，一次性发送出去。这样可以减少网络10，提升消息发送的吞吐量。

![image-20250824232516700](./assets/image-20250824232516700.png)

## 事务消息

![image-20250824233023651](./assets/image-20250824233023651.png)

![image-20250824233123014](./assets/image-20250824233123014.png)

![image-20250824233541462](./assets/image-20250824233541462.png)

HALF_MESSAGE：会转存到系统TOPIC中。

## ACL权限控制机制

应用场景:RocketMQ提供了针对队列、用户等不同维度的非常全面的权限管理机制，通常来说，RocketMQ作为一个内部服务，是不需要进行权限控制的，但是，如果要通过RocketMQ进行跨部门甚至跨公司的合作，权限控制的重要性就显现出来了。

权限控制体系:

- RocketMQ针对每个Topic，就有完整的权限控制。比如，在控制平台中，就可以很方便的给每个Topic配置权限。（可选2（不可读写）、4（可读不可写）、6（可读可写））

  ![image-20250824234919726](./assets/image-20250824234919726.png)

## SpringBoot整合

![image-20250825204006142](./assets/image-20250825204006142.png)

![image-20250825204312054](./assets/image-20250825204312054.png)

![image-20250825204355046](./assets/image-20250825204355046.png)

