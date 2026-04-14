/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka.network

import java.io.IOException
import java.net._
import java.nio.ByteBuffer
import java.nio.channels.{Selector => NSelector, _}
import java.util
import java.util.Optional
import java.util.concurrent._
import java.util.concurrent.atomic._
import kafka.cluster.EndPoint
import kafka.network.Processor._
import kafka.network.RequestChannel.{CloseConnectionResponse, EndThrottlingResponse, NoOpResponse, SendResponse, StartThrottlingResponse}
import kafka.network.SocketServer._
//hg! import에 kafkaApis, RequestLocal 추가 
import kafka.server.{ApiVersionManager, BrokerReconfigurable, KafkaConfig, KafkaApis}
import org.apache.kafka.server.common.RequestLocal
//import kafka.server.{ApiVersionManager, BrokerReconfigurable, KafkaConfig}
import org.apache.kafka.common.message.ApiMessageType.ListenerType
import kafka.utils._
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.errors.{InvalidRequestException, UnsupportedVersionException}
import org.apache.kafka.common.memory.{MemoryPool, SimpleMemoryPool}
import org.apache.kafka.common.metrics._
import org.apache.kafka.common.metrics.stats.{Avg, CumulativeSum, Meter, Rate}
import org.apache.kafka.common.network.KafkaChannel.{ChannelMuteEvent, ChannelMuteState}
import org.apache.kafka.common.network.{ChannelBuilder, ChannelBuilders, ClientInformation, KafkaChannel, ListenerName, ListenerReconfigurable, NetworkSend, Selectable, Send, ServerConnectionId, Selector => KSelector}
import org.apache.kafka.common.protocol.ApiKeys
import org.apache.kafka.common.requests.{ApiVersionsRequest, RequestContext, RequestHeader}
import org.apache.kafka.common.security.auth.SecurityProtocol
import org.apache.kafka.common.utils.{KafkaThread, LogContext, Time, Utils}
import org.apache.kafka.common.{Endpoint, KafkaException, MetricName, Reconfigurable}
import org.apache.kafka.network.{ConnectionQuotaEntity, ConnectionThrottledException, SocketServerConfigs, TooManyConnectionsException}
import org.apache.kafka.security.CredentialProvider
import org.apache.kafka.server.ServerSocketFactory
import org.apache.kafka.server.config.QuotaConfig
import org.apache.kafka.server.metrics.KafkaMetricsGroup
import org.apache.kafka.server.network.ConnectionDisconnectListener
import org.apache.kafka.server.quota.QuotaUtils
import org.apache.kafka.server.util.FutureUtils
import org.slf4j.event.Level

import scala.collection._
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.control.ControlThrowable

//hg! migration 변수 위해 추가 
//import java.util.PriorityQueue
import System.nanoTime
//mport java.util.Comparator
//hg! logger 추가 
import org.slf4j.LoggerFactory
private object  ChannelRequestLogger{
  val logger = LoggerFactory.getLogger("channel.requests")
}
//여기까지 



/**
 * Handles new connections, requests and responses to and from broker.
 * Kafka supports two types of request planes :
 *  - data-plane :
 *    - Handles requests from clients and other brokers in the cluster.
 *    - The threading model is
 *      1 Acceptor thread per listener, that handles new connections.
 *      It is possible to configure multiple data-planes by specifying multiple "," separated endpoints for "listeners" in KafkaConfig.
 *      Acceptor has N Processor threads that each have their own selector and read requests from sockets
 *      M Handler threads that handle requests and produce responses back to the processor threads for writing.
 */
class SocketServer(
  val config: KafkaConfig,
  val metrics: Metrics,
  val time: Time,
  val credentialProvider: CredentialProvider,
  val apiVersionManager: ApiVersionManager,
  val socketFactory: ServerSocketFactory = ServerSocketFactory.INSTANCE,
  val connectionDisconnectListeners: Seq[ConnectionDisconnectListener] = Seq.empty
) extends Logging with BrokerReconfigurable {

  private val metricsGroup = new KafkaMetricsGroup(this.getClass)

  private val maxQueuedRequests = config.queuedMaxRequests

  protected val nodeId: Int = config.brokerId

  private val logContext = new LogContext(s"[SocketServer listenerType=${apiVersionManager.listenerType}, nodeId=$nodeId] ")

  this.logIdent = logContext.logPrefix

  private val memoryPoolSensor = metrics.sensor("MemoryPoolUtilization")
  private val memoryPoolDepletedPercentMetricName = metrics.metricName("MemoryPoolAvgDepletedPercent", MetricsGroup)
  private val memoryPoolDepletedTimeMetricName = metrics.metricName("MemoryPoolDepletedTimeTotal", MetricsGroup)
  memoryPoolSensor.add(new Meter(TimeUnit.MILLISECONDS, memoryPoolDepletedPercentMetricName, memoryPoolDepletedTimeMetricName))
  private val memoryPool = if (config.queuedMaxBytes > 0) new SimpleMemoryPool(config.queuedMaxBytes, config.socketRequestMaxBytes, false, memoryPoolSensor) else MemoryPool.NONE
  // data-plane
  private[network] val dataPlaneAcceptors = new ConcurrentHashMap[EndPoint, DataPlaneAcceptor]()
  val dataPlaneRequestChannel = new RequestChannel(maxQueuedRequests, DataPlaneAcceptor.MetricPrefix, time, apiVersionManager.newRequestMetrics)

  private[this] val nextProcessorId: AtomicInteger = new AtomicInteger(0)
  val connectionQuotas = new ConnectionQuotas(config, time, metrics)

  /**
   * A future which is completed once all the authorizer futures are complete.
   */
  private val allAuthorizerFuturesComplete = new CompletableFuture[Void]

  /**
   * True if the SocketServer is stopped. Must be accessed under the SocketServer lock.
   */
  private var stopped = false

  // Socket server metrics
  metricsGroup.newGauge(s"${DataPlaneAcceptor.MetricPrefix}NetworkProcessorAvgIdlePercent", () => SocketServer.this.synchronized {
    val dataPlaneProcessors = dataPlaneAcceptors.asScala.values.flatMap(a => a.processors)
    val ioWaitRatioMetricNames = dataPlaneProcessors.map { p =>
      metrics.metricName("io-wait-ratio", MetricsGroup, p.metricTags)
    }
    if (dataPlaneProcessors.isEmpty) {
      1.0
    } else {
      ioWaitRatioMetricNames.map { metricName =>
        Option(metrics.metric(metricName)).fold(0.0)(m => Math.min(m.metricValue.asInstanceOf[Double], 1.0))
      }.sum / dataPlaneProcessors.size
    }
  })

  metricsGroup.newGauge("MemoryPoolAvailable", () => memoryPool.availableMemory)
  metricsGroup.newGauge("MemoryPoolUsed", () => memoryPool.size() - memoryPool.availableMemory)
  metricsGroup.newGauge(s"${DataPlaneAcceptor.MetricPrefix}ExpiredConnectionsKilledCount", () => SocketServer.this.synchronized {
    val dataPlaneProcessors = dataPlaneAcceptors.asScala.values.flatMap(a => a.processors)
    val expiredConnectionsKilledCountMetricNames = dataPlaneProcessors.map { p =>
      metrics.metricName("expired-connections-killed-count", MetricsGroup, p.metricTags)
    }
    expiredConnectionsKilledCountMetricNames.map { metricName =>
      Option(metrics.metric(metricName)).fold(0.0)(m => m.metricValue.asInstanceOf[Double])
    }.sum
  })

  // Create acceptors and processors for the statically configured endpoints when the
  // SocketServer is constructed. Note that this just opens the ports and creates the data
  // structures. It does not start the acceptors and processors or their associated JVM
  // threads.
  if (apiVersionManager.listenerType.equals(ListenerType.CONTROLLER)) {
    config.controllerListeners.foreach(createDataPlaneAcceptorAndProcessors)
  } else {
    config.dataPlaneListeners.foreach(createDataPlaneAcceptorAndProcessors)
  }

  // Processors are now created by each Acceptor. However to preserve compatibility, we need to number the processors
  // globally, so we keep the nextProcessorId counter in SocketServer
  def nextProcessorId(): Int = {
    nextProcessorId.getAndIncrement()
  }

  /**
   * This method enables request processing for all endpoints managed by this SocketServer. Each
   * endpoint will be brought up asynchronously as soon as its associated future is completed.
   * Therefore, we do not know that any particular request processor will be running by the end of
   * this function -- just that it might be running.
   *
   * @param authorizerFutures     Future per [[EndPoint]] used to wait before starting the
   *                              processor corresponding to the [[EndPoint]]. Any endpoint
   *                              that does not appear in this map will be started once all
   *                              authorizerFutures are complete.
   *
   * @return                      A future which is completed when all of the acceptor threads have
   *                              successfully started. If any of them do not start, the future will
   *                              be completed with an exception.
   */
  def enableRequestProcessing(
    authorizerFutures: Map[Endpoint, CompletableFuture[Void]]
  ): CompletableFuture[Void] = this.synchronized {
    if (stopped) {
      throw new RuntimeException("Can't enable request processing: SocketServer is stopped.")
    }

    def chainAcceptorFuture(acceptor: Acceptor): Unit = {
      // Because of ephemeral ports, we need to match acceptors to futures by looking at
      // the listener name, rather than the endpoint object.
      val authorizerFuture = authorizerFutures.find {
        case (endpoint, _) => acceptor.endPoint.listenerName.value().equals(endpoint.listenerName().get())
      } match {
        case None => allAuthorizerFuturesComplete
        case Some((_, future)) => future
      }
      authorizerFuture.whenComplete((_, e) => {
        if (e != null) {
          // If the authorizer failed to start, fail the acceptor's startedFuture.
          acceptor.startedFuture.completeExceptionally(e)
        } else {
          // Once the authorizer has started, attempt to start the associated acceptor. The Acceptor.start()
          // function will complete the acceptor started future (either successfully or not)
          acceptor.start()
        }
      })
    }

    info("Enabling request processing.")
    dataPlaneAcceptors.values().forEach(chainAcceptorFuture)
    FutureUtils.chainFuture(CompletableFuture.allOf(authorizerFutures.values.toArray: _*),
        allAuthorizerFuturesComplete)

    // Construct a future that will be completed when all Acceptors have been successfully started.
    // Alternately, if any of them fail to start, this future will be completed exceptionally.
    val enableFuture = new CompletableFuture[Void]
    FutureUtils.chainFuture(CompletableFuture.allOf(dataPlaneAcceptors.values().asScala.toArray.map(_.startedFuture): _*), enableFuture)
    enableFuture
  }

  private def createDataPlaneAcceptorAndProcessors(endpoint: EndPoint): Unit = synchronized {
    if (stopped) {
      throw new RuntimeException("Can't create new data plane acceptor and processors: SocketServer is stopped.")
    }
    val parsedConfigs = config.valuesFromThisConfigWithPrefixOverride(endpoint.listenerName.configPrefix)
    connectionQuotas.addListener(config, endpoint.listenerName)
    val isPrivilegedListener = config.interBrokerListenerName == endpoint.listenerName
    val dataPlaneAcceptor = createDataPlaneAcceptor(endpoint, isPrivilegedListener, dataPlaneRequestChannel)
    config.addReconfigurable(dataPlaneAcceptor)
    dataPlaneAcceptor.configure(parsedConfigs)
    dataPlaneAcceptors.put(endpoint, dataPlaneAcceptor)
    info(s"Created data-plane acceptor and processors for endpoint : ${endpoint.listenerName}")
  }

  private def endpoints = config.listeners.map(l => l.listenerName -> l).toMap

  protected def createDataPlaneAcceptor(endPoint: EndPoint, isPrivilegedListener: Boolean, requestChannel: RequestChannel): DataPlaneAcceptor = {
    new DataPlaneAcceptor(this, endPoint, config, nodeId, connectionQuotas, time, isPrivilegedListener, requestChannel, metrics, credentialProvider, logContext, memoryPool, apiVersionManager)
  }

  /**
   * Stop processing requests and new connections.
   */
  def stopProcessingRequests(): Unit = synchronized {
    if (!stopped) {
      stopped = true
      info("Stopping socket server request processors")
      dataPlaneAcceptors.asScala.values.foreach(_.beginShutdown())
      dataPlaneAcceptors.asScala.values.foreach(_.close())
      dataPlaneRequestChannel.clear()
      info("Stopped socket server request processors")
    }
  }

  /**
   * Shutdown the socket server. If still processing requests, shutdown
   * acceptors and processors first.
   */
  def shutdown(): Unit = {
    info("Shutting down socket server")
    allAuthorizerFuturesComplete.completeExceptionally(new TimeoutException("The socket " +
      "server was shut down before the Authorizer could be completely initialized."))
    this.synchronized {
      stopProcessingRequests()
      dataPlaneRequestChannel.shutdown()
      connectionQuotas.close()
    }
    info("Shutdown completed")
  }

  def boundPort(listenerName: ListenerName): Int = {
    try {
      val acceptor = dataPlaneAcceptors.get(endpoints(listenerName))
      if (acceptor != null) {
        acceptor.localPort
      } else {
        throw new KafkaException("Could not find listenerName : " + listenerName + " in data-plane.")
      }
    } catch {
      case e: Exception =>
        throw new KafkaException("Tried to check for port of non-existing protocol", e)
    }
  }

  /**
   * This method is called to dynamically add listeners.
   */
  def addListeners(listenersAdded: Seq[EndPoint]): Unit = synchronized {
    if (stopped) {
      throw new RuntimeException("can't add new listeners: SocketServer is stopped.")
    }
    info(s"Adding data-plane listeners for endpoints $listenersAdded")
    listenersAdded.foreach { endpoint =>
      createDataPlaneAcceptorAndProcessors(endpoint)
      val acceptor = dataPlaneAcceptors.get(endpoint)
      // There is no authorizer future for this new listener endpoint. So start the
      // listener once all authorizer futures are complete.
      allAuthorizerFuturesComplete.whenComplete((_, e) => {
        if (e != null) {
          acceptor.startedFuture.completeExceptionally(e)
        } else {
          acceptor.start()
        }
      })
    }
  }

  def removeListeners(listenersRemoved: Seq[EndPoint]): Unit = synchronized {
    info(s"Removing data-plane listeners for endpoints $listenersRemoved")
    listenersRemoved.foreach { endpoint =>
      connectionQuotas.removeListener(config, endpoint.listenerName)
      dataPlaneAcceptors.asScala.remove(endpoint).foreach { acceptor =>
        acceptor.beginShutdown()
        acceptor.close()
        config.removeReconfigurable(acceptor)
      }
    }
  }

  override def reconfigurableConfigs: Set[String] = SocketServer.ReconfigurableConfigs

  override def validateReconfiguration(newConfig: KafkaConfig): Unit = {

  }

  override def reconfigure(oldConfig: KafkaConfig, newConfig: KafkaConfig): Unit = {
    val maxConnectionsPerIp = newConfig.maxConnectionsPerIp
    if (maxConnectionsPerIp != oldConfig.maxConnectionsPerIp) {
      info(s"Updating maxConnectionsPerIp: $maxConnectionsPerIp")
      connectionQuotas.updateMaxConnectionsPerIp(maxConnectionsPerIp)
    }
    val maxConnectionsPerIpOverrides = newConfig.maxConnectionsPerIpOverrides
    if (maxConnectionsPerIpOverrides != oldConfig.maxConnectionsPerIpOverrides) {
      info(s"Updating maxConnectionsPerIpOverrides: ${maxConnectionsPerIpOverrides.map { case (k, v) => s"$k=$v" }.mkString(",")}")
      connectionQuotas.updateMaxConnectionsPerIpOverride(maxConnectionsPerIpOverrides)
    }
    val maxConnections = newConfig.maxConnections
    if (maxConnections != oldConfig.maxConnections) {
      info(s"Updating broker-wide maxConnections: $maxConnections")
      connectionQuotas.updateBrokerMaxConnections(maxConnections)
    }
    val maxConnectionRate = newConfig.maxConnectionCreationRate
    if (maxConnectionRate != oldConfig.maxConnectionCreationRate) {
      info(s"Updating broker-wide maxConnectionCreationRate: $maxConnectionRate")
      connectionQuotas.updateBrokerMaxConnectionRate(maxConnectionRate)
    }
  }

  // For test usage
  private[network] def connectionCount(address: InetAddress): Int =
    Option(connectionQuotas).fold(0)(_.get(address))

  // For test usage
  def dataPlaneAcceptor(listenerName: String): Option[DataPlaneAcceptor] = {
    dataPlaneAcceptors.asScala.foreach { case (endPoint, acceptor) =>
      if (endPoint.listenerName.value() == listenerName)
        return Some(acceptor)
    }
    None
  }

  //hg! KafkaApis 추가 
  var apis: KafkaApis = _
  //ControllerServer에서는 호출 X, BrokerServer에서 KafkaApis생성 후 호출 
  def setKafkaApis(dataPlaneRequestProcessor: KafkaApis): Unit = {
    this.apis = dataPlaneRequestProcessor
  }
  def getKafkaApis(): KafkaApis = {
    this.apis
  }
  //여기까지

}

object SocketServer {
  val MetricsGroup = "socket-server-metrics"

  val ReconfigurableConfigs: Set[String] = Set(
    SocketServerConfigs.MAX_CONNECTIONS_PER_IP_CONFIG,
    SocketServerConfigs.MAX_CONNECTIONS_PER_IP_OVERRIDES_CONFIG,
    SocketServerConfigs.MAX_CONNECTIONS_CONFIG,
    SocketServerConfigs.MAX_CONNECTION_CREATION_RATE_CONFIG)

  val ListenerReconfigurableConfigs: Set[String] = Set(SocketServerConfigs.MAX_CONNECTIONS_CONFIG, SocketServerConfigs.MAX_CONNECTION_CREATION_RATE_CONFIG)

  def closeSocket(channel: SocketChannel): Unit = {
    Utils.closeQuietly(channel.socket, "channel socket")
    Utils.closeQuietly(channel, "channel")
  }
}

object DataPlaneAcceptor {
  val ThreadPrefix: String = "data-plane"
  val MetricPrefix: String = ""
  val ListenerReconfigurableConfigs: Set[String] = Set(SocketServerConfigs.NUM_NETWORK_THREADS_CONFIG)
}

class DataPlaneAcceptor(socketServer: SocketServer,
                        endPoint: EndPoint,
                        config: KafkaConfig,
                        nodeId: Int,
                        connectionQuotas: ConnectionQuotas,
                        time: Time,
                        isPrivilegedListener: Boolean,
                        requestChannel: RequestChannel,
                        metrics: Metrics,
                        credentialProvider: CredentialProvider,
                        logContext: LogContext,
                        memoryPool: MemoryPool,
                        apiVersionManager: ApiVersionManager)
  extends Acceptor(socketServer,
                   endPoint,
                   config,
                   nodeId,
                   connectionQuotas,
                   time,
                   isPrivilegedListener,
                   requestChannel,
                   metrics,
                   credentialProvider,
                   logContext,
                   memoryPool,
                   apiVersionManager) with ListenerReconfigurable {

  override def metricPrefix(): String = DataPlaneAcceptor.MetricPrefix
  override def threadPrefix(): String = DataPlaneAcceptor.ThreadPrefix

  /**
   * Returns the listener name associated with this reconfigurable. Listener-specific
   * configs corresponding to this listener name are provided for reconfiguration.
   */
  override def listenerName(): ListenerName = endPoint.listenerName

  /**
   * Returns the names of configs that may be reconfigured.
   */
  override def reconfigurableConfigs(): util.Set[String] = DataPlaneAcceptor.ListenerReconfigurableConfigs.asJava


  /**
   * Validates the provided configuration. The provided map contains
   * all configs including any reconfigurable configs that may be different
   * from the initial configuration. Reconfiguration will be not performed
   * if this method throws any exception.
   *
   * @throws ConfigException if the provided configs are not valid. The exception
   *                         message from ConfigException will be returned to the client in
   *                         the AlterConfigs response.
   */
  override def validateReconfiguration(configs: util.Map[String, _]): Unit = {
    configs.forEach { (k, v) =>
      if (reconfigurableConfigs().contains(k)) {
        val newValue = v.asInstanceOf[Int]
        val oldValue = processors.length
        if (newValue != oldValue) {
          val errorMsg = s"Dynamic thread count update validation failed for $k=$v"
          if (newValue <= 0)
            throw new ConfigException(s"$errorMsg, value should be at least 1")
          if (newValue < oldValue / 2)
            throw new ConfigException(s"$errorMsg, value should be at least half the current value $oldValue")
          if (newValue > oldValue * 2)
            throw new ConfigException(s"$errorMsg, value should not be greater than double the current value $oldValue")
        }
      }
    }
  }

  /**
   * Reconfigures this instance with the given key-value pairs. The provided
   * map contains all configs including any reconfigurable configs that
   * may have changed since the object was initially configured using
   * [[org.apache.kafka.common.Configurable#configure( Map )]]. This method will only be invoked if
   * the configs have passed validation using [[validateReconfiguration( Map )]].
   */
  override def reconfigure(configs: util.Map[String, _]): Unit = {
    val newNumNetworkThreads = configs.get(SocketServerConfigs.NUM_NETWORK_THREADS_CONFIG).asInstanceOf[Int]

    if (newNumNetworkThreads != processors.length) {
      info(s"Resizing network thread pool size for ${endPoint.listenerName} listener from ${processors.length} to $newNumNetworkThreads")
      if (newNumNetworkThreads > processors.length) {
        addProcessors(newNumNetworkThreads - processors.length)
      } else if (newNumNetworkThreads < processors.length) {
        removeProcessors(processors.length - newNumNetworkThreads)
      }
    }
  }

  /**
   * Configure this class with the given key-value pairs
   */
  override def configure(configs: util.Map[String, _]): Unit = {
    addProcessors(configs.get(SocketServerConfigs.NUM_NETWORK_THREADS_CONFIG).asInstanceOf[Int])

    //hg! migration configure(processor만드는 함수)에 addNewProcessors 추가 
    // addStaticNewProcessors(2) // -> 정적으로 생성하는 방식 (현재 api로 요청받으면 동적으로 생성)
    addNewProcessors(4)
    //acceptor-processors 연결시켜주는 thread(필요해지면 추가 구현.)
    //addConnectingProcessor()
  }
}

/**
 * Thread that accepts and configures new connections. There is one of these per endpoint.
 */
private[kafka] abstract class Acceptor(val socketServer: SocketServer,
                                       val endPoint: EndPoint,
                                       var config: KafkaConfig,
                                       nodeId: Int,
                                       val connectionQuotas: ConnectionQuotas,
                                       time: Time,
                                       isPrivilegedListener: Boolean,
                                       requestChannel: RequestChannel,
                                       metrics: Metrics,
                                       credentialProvider: CredentialProvider,
                                       logContext: LogContext,
                                       memoryPool: MemoryPool,
                                       apiVersionManager: ApiVersionManager)
  extends Runnable with Logging {

  private val metricsGroup = new KafkaMetricsGroup(this.getClass)

  val shouldRun = new AtomicBoolean(true)

  def metricPrefix(): String
  def threadPrefix(): String

  private val sendBufferSize = config.socketSendBufferBytes
  private val recvBufferSize = config.socketReceiveBufferBytes
  private val listenBacklogSize = config.socketListenBacklogSize

  private val nioSelector = NSelector.open()

  // If the port is configured as 0, we are using a wildcard port, so we need to open the socket
  // before we can find out what port we have. If it is set to a nonzero value, defer opening
  // the socket until we start the Acceptor. The reason for deferring the socket opening is so
  // that systems which assume that the socket being open indicates readiness are not confused.
  private[network] var serverChannel: ServerSocketChannel  = _
  private[network] val localPort: Int  = if (endPoint.port != 0) {
    endPoint.port
  } else {
    serverChannel = openServerSocket(endPoint.host, endPoint.port, listenBacklogSize)
    val newPort = serverChannel.socket().getLocalPort
    info(s"Opened wildcard endpoint ${endPoint.host}:$newPort")
    newPort
  }

  //기존코드 
  //private[network] val processors = new ArrayBuffer[Processor]()

  //hg! processor생성. BrokerServer에 한해서만 newprocessor 생성 
  private[network] val processors = new ArrayBuffer[Processor]()
  private[network] val newprocessors = new ArrayBuffer[Processor]()
  private[network] val staticnewprocessors =  new ArrayBuffer[Processor]()
  //hg! api추가 
  private[network] val dynamicStaticProcessors = new ConcurrentHashMap[String, Processor]()
  private[network] val connectingprocessors = new ArrayBuffer[Processor]()
  private val brokerCheck: Int = if (apiVersionManager.listenerType.equals(ListenerType.CONTROLLER)) {
    // CONTROLLER인 경우
    newprocessors.clear()
    staticnewprocessors.clear()
    0
    } else {
    // CONTROLLER가 아닌 경우
    1
  }
  //여기까지 


  // Build the metric name explicitly in order to keep the existing name for compatibility
  private val backwardCompatibilityMetricGroup = new KafkaMetricsGroup("kafka.network", "Acceptor")
  private val blockedPercentMeterMetricName = backwardCompatibilityMetricGroup.metricName(
    s"${metricPrefix()}AcceptorBlockedPercent",
    Map(ListenerMetricTag -> endPoint.listenerName.value).asJava)
  private val blockedPercentMeter = metricsGroup.newMeter(blockedPercentMeterMetricName,"blocked time", TimeUnit.NANOSECONDS)
  private var currentProcessorIndex = 0
  private[network] val throttledSockets = new mutable.PriorityQueue[DelayedCloseSocket]()
  private val started = new AtomicBoolean()
  private[network] val startedFuture = new CompletableFuture[Void]()
  private var dedicateManager: Option[DedicateManager] = None

  val thread: KafkaThread = KafkaThread.nonDaemon(
    s"${threadPrefix()}-kafka-socket-acceptor-${endPoint.listenerName}-${endPoint.securityProtocol}-${endPoint.port}",
    this)

  def start(): Unit = synchronized {
    try {
      if (!shouldRun.get()) {
        throw new ClosedChannelException()
      }
      if (serverChannel == null) {
        serverChannel = openServerSocket(endPoint.host, endPoint.port, listenBacklogSize)
        debug(s"Opened endpoint ${endPoint.host}:${endPoint.port}")
      }
      debug(s"Starting processors for listener ${endPoint.listenerName}")
      processors.foreach(_.start())

      //hg! newprocessors start
      debug(s"Starting processors for listener ${endPoint.listenerName}")
      if(brokerCheck == 1){ //controller에서 만들어지는 socketserver이면, 생성X
        newprocessors.foreach(_.start())
        staticnewprocessors.foreach(_.start())
        //connectingprocessors.foreach(_.start())

        //hg! Manager 생성 - broker에서만 
        if (dedicateManager.isEmpty) {
          val manager = new DedicateManager(processors, newprocessors)
          dedicateManager = Some(manager)
          manager.start()
        }

      }
      //여기까지 

      debug(s"Starting acceptor thread for listener ${endPoint.listenerName}")
      thread.start()
      startedFuture.complete(null)
      started.set(true)
    } catch {
      case e: ClosedChannelException =>
        debug(s"Refusing to start acceptor for ${endPoint.listenerName} since the acceptor has already been shut down.")
        startedFuture.completeExceptionally(e)
      case t: Throwable =>
        error(s"Unable to start acceptor for ${endPoint.listenerName}", t)
        startedFuture.completeExceptionally(new RuntimeException(s"Unable to start acceptor for ${endPoint.listenerName}", t))
    }
  }

  private[network] case class DelayedCloseSocket(socket: SocketChannel, endThrottleTimeMs: Long) extends Ordered[DelayedCloseSocket] {
    override def compare(that: DelayedCloseSocket): Int = endThrottleTimeMs compare that.endThrottleTimeMs
  }

  private[network] def removeProcessors(removeCount: Int): Unit = synchronized {
    // Shutdown `removeCount` processors. Remove them from the processor list first so that no more
    // connections are assigned. Shutdown the removed processors, closing the selector and its connections.
    // The processors are then removed from `requestChannel` and any pending responses to these processors are dropped.
    val toRemove = processors.takeRight(removeCount)
    processors.remove(processors.size - removeCount, removeCount)
    toRemove.foreach(_.close())
    toRemove.foreach(processor => requestChannel.removeProcessor(processor.id))
  }

  //hg! migration remove new processors
  private[network] def removeNewProcessors(id: Int): Unit = synchronized {

    val targetOpt = newprocessors.find(_.id == id)
    targetOpt.foreach{ processor => 
      newprocessors -= processor

      processor.close()
      requestChannel.removeProcessor(processor.id)
    }
  }

  def beginShutdown(): Unit = {
    if (shouldRun.getAndSet(false)) {
      dedicateManager.foreach(_.shutdown())
      wakeup()
      synchronized {
        processors.foreach(_.beginShutdown())
      }
    }
  }

  def close(): Unit = {
    beginShutdown()
    thread.join()
    dedicateManager.foreach(_.awaitShutdown())
    dedicateManager = None
    if (!started.get) {
      closeAll()
    }
    synchronized {
      processors.foreach(_.close())
    }
  }

  /**
   * Accept loop that checks for new connection attempts
   */
  override def run(): Unit = {
    serverChannel.register(nioSelector, SelectionKey.OP_ACCEPT)
    try {
      while (shouldRun.get()) {
        try {
          acceptNewConnections()
          closeThrottledConnections()
        }
        catch {
          // We catch all the throwables to prevent the acceptor thread from exiting on exceptions due
          // to a select operation on a specific channel or a bad request. We don't want
          // the broker to stop responding to requests from other clients in these scenarios.
          case e: ControlThrowable => throw e
          case e: Throwable => error("Error occurred", e)
        }
      }
    } finally {
      closeAll()
    }
  }

  private def closeAll(): Unit = {
    debug("Closing server socket, selector, and any throttled sockets.")
    // The serverChannel will be null if Acceptor's thread is not started
    Utils.closeQuietly(serverChannel, "Acceptor serverChannel")
    Utils.closeQuietly(nioSelector, "Acceptor nioSelector")
    throttledSockets.foreach(throttledSocket => closeSocket(throttledSocket.socket))
    throttledSockets.clear()
  }

  /**
   * Create a server socket to listen for connections on.
   */
  private def openServerSocket(host: String, port: Int, listenBacklogSize: Int): ServerSocketChannel = {
    val socketAddress = if (Utils.isBlank(host)) {
      new InetSocketAddress(port)
    } else {
      new InetSocketAddress(host, port)
    }
    val serverChannel = socketServer.socketFactory.openServerSocket(
      endPoint.listenerName.value(),
      socketAddress,
      listenBacklogSize,
      recvBufferSize)
    info(s"Awaiting socket connections on ${socketAddress.getHostString}:${serverChannel.socket.getLocalPort}.")
    serverChannel
  }

  /**
   * Listen for new connections and assign accepted connections to processors using round-robin.
   */
  private def acceptNewConnections(): Unit = {
    val ready = nioSelector.select(500)
    if (ready > 0) {
      val keys = nioSelector.selectedKeys()
      val iter = keys.iterator()
      while (iter.hasNext && shouldRun.get()) {
        try {
          val key = iter.next
          iter.remove()

          if (key.isAcceptable) {
            accept(key).foreach { socketChannel =>
              // Assign the channel to the next processor (using round-robin) to which the
              // channel can be added without blocking. If newConnections queue is full on
              // all processors, block until the last one is able to accept a connection.
              var retriesLeft = synchronized(processors.length)
              var processor: Processor = null
              do {
                retriesLeft -= 1
                processor = synchronized {
                  // adjust the index (if necessary) and retrieve the processor atomically for
                  // correct behaviour in case the number of processors is reduced dynamically
                  currentProcessorIndex = currentProcessorIndex % processors.length
                  processors(currentProcessorIndex)
                }
                currentProcessorIndex += 1
              } while (!assignNewConnection(socketChannel, processor, retriesLeft == 0))
            }
          } else
            throw new IllegalStateException("Unrecognized key state for acceptor thread.")
        } catch {
          case e: Throwable => error("Error while accepting connection", e)
        }
      }
    }
  }

  /**
   * Accept a new connection
   */
  private def accept(key: SelectionKey): Option[SocketChannel] = {
    val serverSocketChannel = key.channel().asInstanceOf[ServerSocketChannel]
    val socketChannel = serverSocketChannel.accept()
    try {
      connectionQuotas.inc(endPoint.listenerName, socketChannel.socket.getInetAddress, blockedPercentMeter)
      configureAcceptedSocketChannel(socketChannel)
      Some(socketChannel)
    } catch {
      case e: TooManyConnectionsException =>
        info(s"Rejected connection from ${e.ip}, address already has the configured maximum of ${e.count} connections.")
        connectionQuotas.closeChannel(this, endPoint.listenerName, socketChannel)
        None
      case e: ConnectionThrottledException =>
        val ip = socketChannel.socket.getInetAddress
        debug(s"Delaying closing of connection from $ip for ${e.throttleTimeMs} ms")
        val endThrottleTimeMs = e.startThrottleTimeMs + e.throttleTimeMs
        throttledSockets += DelayedCloseSocket(socketChannel, endThrottleTimeMs)
        None
      case e: IOException =>
        error(s"Encountered an error while configuring the connection, closing it.", e)
        connectionQuotas.closeChannel(this, endPoint.listenerName, socketChannel)
        None
    }
  }

  protected def configureAcceptedSocketChannel(socketChannel: SocketChannel): Unit = {
    socketChannel.configureBlocking(false)
    socketChannel.socket().setTcpNoDelay(true)
    socketChannel.socket().setKeepAlive(true)
    if (sendBufferSize != Selectable.USE_DEFAULT_BUFFER_SIZE)
      socketChannel.socket().setSendBufferSize(sendBufferSize)
  }

  /**
   * Close sockets for any connections that have been throttled.
   */
  private def closeThrottledConnections(): Unit = {
    val timeMs = time.milliseconds
    while (throttledSockets.headOption.exists(_.endThrottleTimeMs < timeMs)) {
      val closingSocket = throttledSockets.dequeue()
      debug(s"Closing socket from ip ${closingSocket.socket.getRemoteAddress}")
      closeSocket(closingSocket.socket)
    }
  }

  private def assignNewConnection(socketChannel: SocketChannel, processor: Processor, mayBlock: Boolean): Boolean = {
    if (processor.accept(socketChannel, mayBlock, blockedPercentMeter)) {
      debug(s"Accepted connection from ${socketChannel.socket.getRemoteSocketAddress} on" +
        s" ${socketChannel.socket.getLocalSocketAddress} and assigned it to processor ${processor.id}," +
        s" sendBufferSize [actual|requested]: [${socketChannel.socket.getSendBufferSize}|$sendBufferSize]" +
        s" recvBufferSize [actual|requested]: [${socketChannel.socket.getReceiveBufferSize}|$recvBufferSize]")
      true
    } else
      false
  }

  /**
   * Wakeup the thread for selection.
   */
  def wakeup(): Unit = nioSelector.wakeup()

  def addProcessors(toCreate: Int): Unit = synchronized {
    val listenerName = endPoint.listenerName
    val securityProtocol = endPoint.securityProtocol
    val listenerProcessors = new ArrayBuffer[Processor]()

    for (_ <- 0 until toCreate) {
      val processor = newProcessor(socketServer.nextProcessorId(), listenerName, securityProtocol, socketServer.connectionDisconnectListeners)

      //hg! Acceptor 넘겨주기
      processor.setDataPlaneAcceptor(this) 
      //hg! numNT 설정하기
      // processor.setNumNT(toCreate)
      //여기까지 

      listenerProcessors += processor
      requestChannel.addProcessor(processor)

      if (started.get) {
        processor.start()
      }
    }
    processors ++= listenerProcessors
  }

  //hg! newProcessors 생성하는 addProcessors함수: addNewProcessors, addConnectingProcessor
  // 몇 개 생성할지는 일단 비워두기 
  def addNewProcessors(toCreate: Int): Unit = synchronized {
    val listenerName = endPoint.listenerName
    val securityProtocol = endPoint.securityProtocol
    val listenerProcessors = new ArrayBuffer[Processor]()

    //val toCreate2 = toCreate*2

    for ( i <- 0 until toCreate ) { //N.T X2 로 생성, config에서 지정할 수 있도록 수정해야댐 
      val processor = newProcessorWithName(socketServer.nextProcessorId(), listenerName, securityProtocol, socketServer.connectionDisconnectListeners, "NewProcessor")
      //api 넘겨주기 
      processor.setDataPlaneAcceptor(this)
      //numNT 설정하기
      // processor.setNumNT(toCreate)
      // //N.T에게 자신을 할당
      // val ntID = i % toCreate
      // processors(ntID).addDT(i)

      listenerProcessors += processor
      requestChannel.addProcessor(processor)

      if (started.get) {
        processor.start()
      }
    }
    newprocessors ++= listenerProcessors 
  }
  def addStaticNewProcessors(toCreate: Int): Unit = synchronized {
    val listenerName = endPoint.listenerName
    val securityProtocol = endPoint.securityProtocol
    val listenerProcessors = new ArrayBuffer[Processor]()

    //val toCreate2 = toCreate*2

    for ( i <- 0 until toCreate ) { //N.T X2 로 생성, config에서 지정할 수 있도록 수정해야댐 
      val processor = newProcessorWithName(socketServer.nextProcessorId(), listenerName, securityProtocol, socketServer.connectionDisconnectListeners, "NewProcessor")
      //api 넘겨주기 
      processor.setDataPlaneAcceptor(this)
      //numNT 설정하기
      // processor.setNumNT(toCreate)
      // //N.T에게 자신을 할당
      // val ntID = i % toCreate
      // processors(ntID).addDT(i)

      listenerProcessors += processor
      requestChannel.addProcessor(processor)

      if (started.get) {
        processor.start()
      }
    }
    staticnewprocessors ++= listenerProcessors 
  }

  //hg! api추가
  def getOrAndCreateProcessor(clientId: String): Processor = synchronized {
    // 1. 이미 이 clientId용으로 만든 게 있다면 반환
    if (dynamicStaticProcessors.containsKey(clientId)) {
      return dynamicStaticProcessors.get(clientId)
    }

    // 2. 없다면 기존 함수를 이용해 1개 생성
    // 이 함수가 실행되면 staticnewprocessors 리스트에 새 프로세서가 추가됨
    // todo: 반환값으로 변경해야함 
    addStaticNewProcessors(1)

    // 3. 방금 생성되어 리스트 맨 뒤에 들어간 놈을 꺼냄
    val newAssigned = staticnewprocessors.last
    
    // 4. 맵에 등록해서 다음 접속 때 재사용하게 함
    dynamicStaticProcessors.put(clientId, newAssigned)
    
    println(s"[Dynamic] Assigned new static processor ${newAssigned.id} to client $clientId")
    newAssigned
  }

  def newProcessor(id: Int,
                   listenerName: ListenerName,
                   securityProtocol: SecurityProtocol,
                   connectionDisconnectListeners: Seq[ConnectionDisconnectListener]): Processor = {
    val name = s"${threadPrefix()}-kafka-network-thread-$nodeId-${endPoint.listenerName}-${endPoint.securityProtocol}-$id"
    new Processor(id,
                  time,
                  config.socketRequestMaxBytes,
                  requestChannel,
                  connectionQuotas,
                  config.connectionsMaxIdleMs,
                  config.failedAuthenticationDelayMs,
                  listenerName,
                  securityProtocol,
                  config,
                  metrics,
                  credentialProvider,
                  memoryPool,
                  logContext,
                  Processor.ConnectionQueueSize,
                  isPrivilegedListener,
                  apiVersionManager,
                  name,
                  connectionDisconnectListeners)
  }
  //hg! newProcessor new(생성): newProcessorWithName
  def newProcessorWithName(id: Int,
                   listenerName: ListenerName,
                   securityProtocol: SecurityProtocol,
                   connectionDisconnectListeners: Seq[ConnectionDisconnectListener],
                   name: String): Processor = {
    new Processor(id,
                  time,
                  config.socketRequestMaxBytes,
                  requestChannel,
                  connectionQuotas,
                  config.connectionsMaxIdleMs,
                  config.failedAuthenticationDelayMs,
                  listenerName,
                  securityProtocol,
                  config,
                  metrics,
                  credentialProvider,
                  memoryPool,
                  logContext,
                  Processor.ConnectionQueueSize,
                  isPrivilegedListener,
                  apiVersionManager,
                  name,
                  connectionDisconnectListeners)
  }
}

private[kafka] object Processor {
  private val IdlePercentMetricName = "IdlePercent"
  val NetworkProcessorMetricTag = "networkProcessor"
  val ListenerMetricTag = "listener"
  val ConnectionQueueSize = 20
  private val LastNumberInClientIdPattern = """.*?(\d+)(?:\D*)$""".r

  private[network] def parseRequestHeader(apiVersionManager: ApiVersionManager, buffer: ByteBuffer): RequestHeader = {
    val header = RequestHeader.parse(buffer)
    if (apiVersionManager.isApiEnabled(header.apiKey, header.apiVersion)) {
      header
    } else if (header.isApiVersionSupported()) {
      throw new InvalidRequestException(s"Received request api key ${header.apiKey} with version ${header.apiVersion} which is not enabled")
    } else {
      throw new UnsupportedVersionException(s"Received request api key ${header.apiKey} with version ${header.apiVersion} which is not supported")
    }
  }

  private[network] def parseDataRateFromClientId(clientId: String): Int = {
    if (clientId == null || clientId.isEmpty) 0
    else {
      clientId match {
        case LastNumberInClientIdPattern(value) => scala.util.Try(value.toInt).getOrElse(0)
        case _ => 0
      }
    }
  }
}

/**
 * Thread that processes all requests from a single connection. There are N of these running in parallel
 * each of which has its own selector
 *
 * @param isPrivilegedListener The privileged listener flag is used as one factor to determine whether
 *                             a certain request is forwarded or not. When the control plane is defined,
 *                             the control plane processor would be fellow broker's choice for sending
 *                             forwarding requests; if the control plane is not defined, the processor
 *                             relying on the inter broker listener would be acting as the privileged listener.
 */
private[kafka] class Processor(
  val id: Int,
  time: Time,
  maxRequestSize: Int,
  requestChannel: RequestChannel,
  connectionQuotas: ConnectionQuotas,
  connectionsMaxIdleMs: Long,
  failedAuthenticationDelayMs: Int,
  listenerName: ListenerName,
  securityProtocol: SecurityProtocol,
  config: KafkaConfig,
  metrics: Metrics,
  credentialProvider: CredentialProvider,
  memoryPool: MemoryPool,
  logContext: LogContext,
  connectionQueueSize: Int,
  isPrivilegedListener: Boolean,
  apiVersionManager: ApiVersionManager,
  threadName: String,
  connectionDisconnectListeners: Seq[ConnectionDisconnectListener]
) extends Runnable with Logging {

  //hg! Processor에게 socketserver가 가지고 있는 KafkaApis 주기 
  var dataPlaneAcceptor: Acceptor = _
  var apis: KafkaApis = _
  def setDataPlaneAcceptor( dataPlaneAcceptor: Acceptor ): Unit = {
    this.dataPlaneAcceptor = dataPlaneAcceptor
  }
  private val ReConnections = new ArrayBlockingQueue[KafkaChannel](connectionQueueSize)
  //처리해야할 reponse 
  var response: RequestChannel.Response = null
  val Name = threadName
  //여기까지 
  //hg! N.T 수, Unused
  var numNT: Int = _
  def setNumNT(num: Int): Unit = {
    numNT = num
  }
  var unusedDTset: Set[Int] = Set()
  def addDT(index: Int): Unit = {
    unusedDTset += index 
  }
  //여기까지 



  private val metricsGroup = new KafkaMetricsGroup(this.getClass)

  val shouldRun: AtomicBoolean = new AtomicBoolean(true)
  private val started: AtomicBoolean = new AtomicBoolean()

  val thread: KafkaThread = KafkaThread.nonDaemon(threadName, this)

  private val newConnections = new ArrayBlockingQueue[SocketChannel](connectionQueueSize)
  private val inflightResponses = mutable.Map[String, RequestChannel.Response]()
  private val responseQueue = new LinkedBlockingDeque[RequestChannel.Response]()

  private[kafka] val metricTags = mutable.LinkedHashMap(
    ListenerMetricTag -> listenerName.value,
    NetworkProcessorMetricTag -> id.toString
  ).asJava

  metricsGroup.newGauge(IdlePercentMetricName, () => {
    Option(metrics.metric(metrics.metricName("io-wait-ratio", MetricsGroup, metricTags))).fold(0.0)(m =>
      Math.min(m.metricValue.asInstanceOf[Double], 1.0))
  },
    // for compatibility, only add a networkProcessor tag to the Yammer Metrics alias (the equivalent Selector metric
    // also includes the listener name)
    Map(NetworkProcessorMetricTag -> id.toString).asJava
  )

  private val expiredConnectionsKilledCount = new CumulativeSum()
  private val expiredConnectionsKilledCountMetricName = metrics.metricName("expired-connections-killed-count", MetricsGroup, metricTags)
  metrics.addMetric(expiredConnectionsKilledCountMetricName, expiredConnectionsKilledCount)

  private[network] val selector = createSelector(
    ChannelBuilders.serverChannelBuilder(
      listenerName,
      listenerName == config.interBrokerListenerName,
      securityProtocol,
      config,
      credentialProvider.credentialCache,
      credentialProvider.tokenCache,
      time,
      logContext,
      version => apiVersionManager.apiVersionResponse(throttleTimeMs = 0, version < 4)
    )
  )

  // Visible to override for testing
  protected[network] def createSelector(channelBuilder: ChannelBuilder): KSelector = {
    channelBuilder match {
      case reconfigurable: Reconfigurable => config.addReconfigurable(reconfigurable)
      case _ =>
    }
    new KSelector(
      maxRequestSize,
      connectionsMaxIdleMs,
      failedAuthenticationDelayMs,
      metrics,
      time,
      "socket-server",
      metricTags,
      false,
      true,
      channelBuilder,
      memoryPool,
      logContext)
  }

  // Connection ids have the format `localAddr:localPort-remoteAddr:remotePort-index`. The index is a
  // non-negative incrementing value that ensures that even if remotePort is reused after a connection is
  // closed, connection ids are not reused while requests from the closed connection are being processed.
  private var nextConnectionIndex = 0

  //hg! processor run 재정의
  override def run(): Unit = {
    try{
      if(threadName == "NewProcessor"){//new Processor의 run 
        while(this.dataPlaneAcceptor.socketServer.getKafkaApis() == null){
              println(s"SocketServer KafkaApis is null")
        }
        this.apis = this.dataPlaneAcceptor.socketServer.getKafkaApis()
        while(shouldRun.get()){
          try{
            // DT로 재등록된 채널이나 handoff된 채널을 먼저 selector에 붙인다.
            configureReConnection() //new connection 처리
            if(!responseQueue.isEmpty){
                  // responseQueue에 쌓인 응답을 먼저 처리해서 채널을 unmute하거나 이동 예약 상태로 만든다.
                  processNewResponses() //purgatory에서 처리된 response 처리 
                  // 응답 전송/완료를 한 번 실제 poll로 진행한다.
                  // NoOpResponse인 경우에도 unmute 직후 poll이 한 번 필요하므로 이 단계가 중요하다.
                  poll() //request 보내거나 
                  // send 완료 후 channel mute state를 마무리하고, 필요하면 다시 arm 한다.
                  processCompletedSends() //OP_Read 등록. MUTED_AND_RESPONSE_PENDING->muted->not_muted
            }
            // 실제 read가 일어나는 구간이다.
            // manager가 보는 flag는 이 poll 이후 completedReceive 처리 결과에 의해 결정된다.
            poll() //request 받음 
            // completedReceives를 직접 처리하면서 PRODUCE ops/flag 입력값을 기록한다.
            processRequest()
            // 끊긴 채널은 produce 관측 상태도 함께 정리한다.
            processDisconnected()
            closeExcessConnections()
            //여기까지가 dedicate Thread 코드   
          }catch{
            case e: Throwable =>
              // 예외가 나도 awaiting 상태가 다음 cycle로 새지 않게 miss 처리부터 수행한다.
              finishProducePollDetection()
              processException("Processor got uncaught exception.", e)
          }
        }
      }
      else{//기존 Processor의 run 
        while (shouldRun.get()) {
          try {
            //println(s"!!!!!!${id}, ${threadName}: Processor")
            // setup any new connections that have been queued up
            configureNewConnections()
            // register any new responses for writing
            processNewResponses()
            // 방금 unmute된 PRODUCE 채널을 "이번 poll에서 completedReceive를 기대하는 채널"로 올린다.
            beginProducePollDetection()
            // 실제 read/write readiness를 가져오는 selector poll이다.
            poll()
            // NT는 completedReceive를 requestChannel로 넘기면서 PRODUCE 입력값도 함께 기록한다.
            processCompletedReceives()
            // 이번 poll 구간에서 신호를 받지 못한 채널은 flag=0으로 마감한다.
            finishProducePollDetection()
            // 응답 전송 완료 후 mute state와 이동 예약 신호를 마무리한다.
            processCompletedSends()
            processDisconnected()
            closeExcessConnections()
          } catch {
            // We catch all the throwables here to prevent the processor thread from exiting. We do this because
            // letting a processor exit might cause a bigger impact on the broker. This behavior might need to be
            // reviewed if we see an exception that needs the entire broker to stop. Usually the exceptions thrown would
            // be either associated with a specific socket channel or a bad request. These exceptions are caught and
            // processed by the individual methods above which close the failing channel and continue processing other
            // channels. So this catch block should only ever see ControlThrowables.
            case e: Throwable =>
              finishProducePollDetection()
              processException("Processor got uncaught exception.", e)
          }
        }
      }
    }finally {
      debug(s"Closing selector - processor $id")
      CoreUtils.swallow(closeAll(), this, Level.ERROR)
    }
  }

  private[network] def processException(errorMessage: String, throwable: Throwable): Unit = {
    throwable match {
      case e: ControlThrowable => throw e
      case e => error(errorMessage, e)
    }
  }

  private def processChannelException(channelId: String, errorMessage: String, throwable: Throwable): Unit = {
    if (openOrClosingChannel(channelId).isDefined) {
      error(s"Closing socket for $channelId because of error", throwable)
      close(channelId)
    }
    processException(errorMessage, throwable)
  }

  private def muteIfChannelIsStillOwned(channel: KafkaChannel, connectionId: String): Unit = {
    val selectionKey = channel.selectionKey()
    val selectorStillTracksChannel =
      Option(selector.channel(connectionId)).contains(channel) ||
        Option(selector.closingChannel(connectionId)).contains(channel)

    if (selectorStillTracksChannel && selectionKey != null && selectionKey.isValid) {
      selector.mute(connectionId)
      handleChannelMuteEvent(connectionId, ChannelMuteEvent.REQUEST_RECEIVED)
    } else {
      clearProducePollDetection(connectionId)
    }
  }

  private def processNewResponses(): Unit = {
    var currentResponse: RequestChannel.Response = null
    while ({currentResponse = dequeueResponse(); currentResponse != null}) {
      val channelId = currentResponse.request.context.connectionId
      try {
        currentResponse match {
          case response: NoOpResponse =>
            // There is no response to send to the client, we need to read more pipelined requests
            // that are sitting in the server's socket buffer
            updateRequestMetrics(response)
            trace(s"Socket server received empty response to send, registering for read: $response")
            // Try unmuting the channel. If there was no quota violation and the channel has not been throttled,
            // it will be unmuted immediately. If the channel has been throttled, it will be unmuted only if the
            // throttling delay has already passed by now.

            //hg! migration
            // 응답이 끝났음을 channel mute state machine에 먼저 알린다.
            handleChannelMuteEvent(channelId, ChannelMuteEvent.RESPONSE_SENT)

            // migration/return이 예약된 PRODUCE 채널은 여기서 unmute하지 않고
            // manager가 가져갈 수 있도록 mute 상태를 유지해야 한다.
            var skipUnmute = false

            if (response.request.header.apiKey == ApiKeys.PRODUCE) {
              // manager가 ownership과 실시간 상태를 읽을 수 있도록 targetChannel 추적 맵을 보장한다.
              if (!selector.targetChannel.containsKey(channelId)) {
                selector.registerChannelInfo(channelId)
              }

              openOrClosingChannel(channelId).foreach { channel =>
                val target = channel.target
                if (target == 1 || target == 2) {
                  // 이 채널은 응답 경계가 끝났으니 이제 이동 가능하다는 신호만 남긴다.
                  channel.muteFormove = 1
                  // 이동 직전에는 다시 unmute하면 안 되므로 여기서 멈춘다.
                  skipUnmute = true
                }
              }
            }

            // PRODUCE 여부와 무관하게 tryUnmuteChannel 은 실행하되 migration 상태면 skip
            if (!skipUnmute) {
              tryUnmuteChannel(channelId)
              if (response.request.header.apiKey == ApiKeys.PRODUCE) {
                armProducePollDetectionIfUnmuted(channelId)
              }
            }
            //여기까지 
            // handleChannelMuteEvent(channelId, ChannelMuteEvent.RESPONSE_SENT)
            // tryUnmuteChannel(channelId)

          case response: SendResponse =>
            sendResponse(response, response.responseSend)
          case response: CloseConnectionResponse =>
            updateRequestMetrics(response)
            trace("Closing socket connection actively according to the response code.")
            close(channelId)
          case _: StartThrottlingResponse =>
            handleChannelMuteEvent(channelId, ChannelMuteEvent.THROTTLE_STARTED)
          case response: EndThrottlingResponse =>
            // Try unmuting the channel. The channel will be unmuted only if the response has already been sent out to
            // the client.
            handleChannelMuteEvent(channelId, ChannelMuteEvent.THROTTLE_ENDED)
            tryUnmuteChannel(channelId)
            if (response.request.header.apiKey == ApiKeys.PRODUCE) {
              armProducePollDetectionIfUnmuted(channelId)
            }
          case _ =>
            throw new IllegalArgumentException(s"Unknown response type: ${currentResponse.getClass}")
        }
      } catch {
        case e: Throwable =>
          processChannelException(channelId, s"Exception while processing response for $channelId", e)
      }
    }
  }

  // `protected` for test usage
  protected[network] def sendResponse(response: RequestChannel.Response, responseSend: Send): Unit = {
    val connectionId = response.request.context.connectionId
    trace(s"Socket server received response to send to $connectionId, registering for write and sending data: $response")
    // `channel` can be None if the connection was closed remotely or if selector closed it for being idle for too long
    if (channel(connectionId).isEmpty) {
      warn(s"Attempting to send response via channel for which there is no open connection, connection id $connectionId")
      response.request.updateRequestMetrics(0L, response)
    }
    // Invoke send for closingChannel as well so that the send is failed and the channel closed properly and
    // removed from the Selector after discarding any pending staged receives.
    // `openOrClosingChannel` can be None if the selector closed the connection because it was idle for too long
    if (openOrClosingChannel(connectionId).isDefined) {
      selector.send(new NetworkSend(connectionId, responseSend))
      inflightResponses += (connectionId -> response)
    }
  }

  private def poll(): Unit = {
    val pollTimeout = if (newConnections.isEmpty) 300 else 0
    try selector.poll(pollTimeout)
    catch {
      case e @ (_: IllegalStateException | _: IOException) =>
        // The exception is not re-thrown and any completed sends/receives/connections/disconnections
        // from this poll will be processed.
        error(s"Processor $id poll failed", e)
    }
  }

  //hg! processResponse함수 
  private def processResponse(currentResponse: RequestChannel.Response): Unit = {
    val channelId = currentResponse.request.context.connectionId
      try {
        currentResponse match {
          case response: NoOpResponse =>
            // There is no response to send to the client, we need to read more pipelined requests
            // that are sitting in the server's socket buffer
            updateRequestMetrics(response)
            trace(s"Socket server received empty response to send, registering for read: $response")
            // Try unmuting the channel. If there was no quota violation and the channel has not been throttled,
            // it will be unmuted immediately. If the channel has been throttled, it will be unmuted only if the
            // throttling delay has already passed by now.
            // handleChannelMuteEvent(channelId, ChannelMuteEvent.RESPONSE_SENT)
            // tryUnmuteChannel(channelId)

            //여기까지가 기존 코드 
            //hg! migration
            // DT에서도 응답 종료를 먼저 channel mute state machine에 반영한다.
            handleChannelMuteEvent(channelId, ChannelMuteEvent.RESPONSE_SENT)

            // 이동 예약이 걸린 PRODUCE 채널은 여기서 unmute하지 않고 manager에게 넘긴다.
            var skipUnmute = false

            if (response.request.header.apiKey == ApiKeys.PRODUCE) {
              // manager가 이 채널을 볼 수 있도록 추적 맵 엔트리를 보장한다.
              if (!selector.targetChannel.containsKey(channelId)) {
                selector.registerChannelInfo(channelId)
              }

              openOrClosingChannel(channelId).foreach { channel =>
                val target = channel.target
                if (target == 1 || target == 2) {
                  // 응답 경계가 끝났음을 manager에게 알려 실제 이동이 가능하게 한다.
                  channel.muteFormove = 1
                  skipUnmute = true
                }
              }
            }

            // PRODUCE 여부와 무관하게 tryUnmuteChannel 은 실행하되 migration 상태면 skip
            if (!skipUnmute) {
              tryUnmuteChannel(channelId)
              if (response.request.header.apiKey == ApiKeys.PRODUCE) {
                armProducePollDetectionIfUnmuted(channelId)
              }
            }
            //여기까지 


          case response: SendResponse =>
            sendResponse(response, response.responseSend)
          case response: CloseConnectionResponse =>
            updateRequestMetrics(response)
            trace("Closing socket connection actively according to the response code.")
            close(channelId)
          case _: StartThrottlingResponse =>
            handleChannelMuteEvent(channelId, ChannelMuteEvent.THROTTLE_STARTED)
          case response: EndThrottlingResponse =>
            // Try unmuting the channel. The channel will be unmuted only if the response has already been sent out to
            // the client.
            handleChannelMuteEvent(channelId, ChannelMuteEvent.THROTTLE_ENDED)
            tryUnmuteChannel(channelId)
            if (response.request.header.apiKey == ApiKeys.PRODUCE) {
              armProducePollDetectionIfUnmuted(channelId)
            }
          case _ =>
            throw new IllegalArgumentException(s"Unknown response type: ${currentResponse.getClass}")
        }
      } catch {
        case e: Throwable =>
          processChannelException(channelId, s"Exception while processing response for $channelId", e)
      }
  }
  //여기까지

  //hg! OPS 측정 변수
  // private var lastCheckedTimeNanos: Long = time.nanoseconds() //100ms 간격 check
  private val channelRequestCount = scala.collection.mutable.Map[String, (KafkaChannel, Int)]().withDefaultValue((null, 0))
  var total_message: Int = 0
  private val armedProducePollChannels: util.Set[String] =
    util.Collections.newSetFromMap(new ConcurrentHashMap[String, java.lang.Boolean]())
  private val awaitingProducePollChannels: util.Set[String] =
    util.Collections.newSetFromMap(new ConcurrentHashMap[String, java.lang.Boolean]())
  // 여기까지 

  private def rememberFirstClientIdAndDataRate(channel: KafkaChannel, clientId: String): Unit = {
    if (channel.firstSeenClientId == null && clientId != null && clientId.nonEmpty) {
      channel.firstSeenClientId = clientId
      channel.firstSeenDataRate = Processor.parseDataRateFromClientId(clientId)
    }

    val infoOpt = Option(selector.targetChannel.get(channel.id()))
    infoOpt.foreach { info =>
      if (info.dataRate == 0 && channel.firstSeenDataRate > 0) {
        info.dataRate = channel.firstSeenDataRate
      }
    }
  }


  //hg! processRequest 함수: 기존 processCompletedReceives처리 + handler역할 
  private val requestLocal = RequestLocal.withThreadConfinedCaching
  private def processRequest(): Unit = {
    // val now = time.nanoseconds()
    // if (now - lastCheckedTimeNanos >= 1000000000L && channelRequestCount.nonEmpty ){ //100ms 간격으로 출력
    //   // println(channelRequestCount.map { case (ids, (count, totalBytes)) => s"${id}: [$ids]: $count"}.mkString("\n"))
    //   if (now - lastCheckedTimeNanos >= 5000000000L) { // 5초 이상 경과한 경우
    //     val newTestMessage = "new test"
    //     ChannelRequestLogger.logger.info(newTestMessage)  // 로그에 "new test" 출력
    //   }
    //   val logContent = channelRequestCount.map{
    //     case (ids, (channel, count)) =>
    //       val logMessage = s"${Name}: ${id}: [$ids]: $count ${channel.getAvgProcessTime}"
    //       channel.zeroGetSum
    //       logMessage
    //   }.mkString("\n")
    //   ChannelRequestLogger.logger.info("\n"+logContent)
    //   channelRequestCount.clear()
    //   lastCheckedTimeNanos = now
    // }

    selector.completedReceives.forEach { receive =>
      try {
        openOrClosingChannel(receive.source) match {
          case Some(channel) =>
            val header = parseRequestHeader(apiVersionManager, receive.payload)
            if (header.apiKey == ApiKeys.SASL_HANDSHAKE && channel.maybeBeginServerReauthentication(receive,
              () => time.nanoseconds()))
              trace(s"Begin re-authentication: $channel")
            else {
              val nowNanos = time.nanoseconds()
              if (channel.serverAuthenticationSessionExpired(nowNanos)) {
                // be sure to decrease connection count and drop any in-flight responses
                debug(s"Disconnecting expired channel: $channel : $header")
                close(channel.id)
                expiredConnectionsKilledCount.record(null, 1, 0)
              } else {
                val connectionId = receive.source
                val context = new RequestContext(header, connectionId, channel.socketAddress, Optional.of(channel.socketPort()),
                  channel.principal, listenerName, securityProtocol, channel.channelMetadataRegistry.clientInformation,
                  isPrivilegedListener, channel.principalSerde)

                val req = new RequestChannel.Request(processor = id, context = context,
                  startTimeNanos = nowNanos, memoryPool, receive.payload, requestChannel.metrics, None)

                rememberFirstClientIdAndDataRate(channel, header.clientId)

                //sh! OPS 측정 (produce)
                val clientId = header.clientId
                if (header.apiKey == ApiKeys.PRODUCE) {
                  // 디버깅용 client별 카운터를 누적한다.
                  val (existingChannel, count) = channelRequestCount.getOrElse(clientId, (channel, 0)) // 기존 채널이 없으면 'channel'을 기본값으로 사용
                  channelRequestCount(clientId) = (existingChannel, count + 1)

                  // manager가 NT ownership을 읽을 수 있도록 추적 맵 엔트리를 보장한다.
                  if (!selector.targetChannel.containsKey(channel.id())) {
                    selector.registerChannelInfo(channel.id())
                  }
                  // PRODUCE completedReceive 1건을 누적 카운터에 기록한다.
                  channel.pendingOps.incrementAndGet()
                  // 이번 cycle에서 관측을 기다리던 채널이면 성공으로 판정해 flag=1을 남긴다.
                  if (awaitingProducePollChannels.remove(channel.id())) {
                    channel.pendingMigrationFlag.set(1)
                  }
                }

                // KIP-511: ApiVersionsRequest is intercepted here to catch the client software name
                // and version. It is done here to avoid wiring things up to the api layer.
                if (header.apiKey == ApiKeys.API_VERSIONS) {
                  val apiVersionsRequest = req.body[ApiVersionsRequest]
                  if (apiVersionsRequest.isValid) {
                    channel.channelMetadataRegistry.registerClientInformation(new ClientInformation(
                      apiVersionsRequest.data.clientSoftwareName,
                      apiVersionsRequest.data.clientSoftwareVersion))
                  }
                }

                // 채널이 이 selector에 남아 있고 key가 유효할 때만 mute state machine을 진행한다.
                // owner 이동이나 close 직후 취소된 key에 대해 mute()를 호출하면 CancelledKeyException이 난다.
                muteIfChannelIsStillOwned(channel, connectionId)

                // sh! important (for no mute)
                /*
                if (header.apiKey != ApiKeys.PRODUCE) {
                  selector.mute(connectionId) //interestOps에서 OP_READ 빼고 Channel mute state로
                  handleChannelMuteEvent(connectionId, ChannelMuteEvent.REQUEST_RECEIVED) //muteState = ChannelMuteState.MUTED_AND_RESPONSE_PENDING;
                }
                */

                //hg! in&out Queueing delay 측정
                //requestChannel.justInRequest(req)
                //val req2 = requestChannel.justOutRequest(300);
                //apis.handle(req2,requestLocal)

                //hg! N.T->D.T 임시 조건을 위한 req count 
                //channel.setNumReq

                // sh! for debugging
                // println(s"apiKey: ${header.apiKey}")
                //req 처리 
                apis.handle(req,requestLocal)//결론은 RequestChannel의 sendResponse함수
                //requestchannel의 sendResponse통해서 response가 할당됨
                //response 있는지 확인한 후 처리 
                if(this.response != null){ //request 바로 처리 가능
                  // sh!
                  // if (this.response.request.header.apiKey() == ApiKeys.FETCH) println("this.response is fetch response")
                  //println("response 있음")
                  //response 처리해주기 
                  processResponse(this.response) //selector에 NetworkSend 추가 & OP_Write 등록
                  //this.response = null
                  if(this.response.isInstanceOf[SendResponse]){
                    //this.response = null
                    //println(s"resposne type SendResponse")
                    //실제로 보내기, OP_Wrtie만 처리해야 됨
                    val channelStartTimeNanos = time.nanoseconds()
                    //println(s"2 ${header.apiKey} Thread id: ${id}, channel.id: ${channel.id}, channel.state: ${channel.state()}")
                    selector.processSend(channel,channelStartTimeNanos,300) // 바로 보냄 
                    //processCompleted해주기
                    //println(s"3 ${header.apiKey} Thread id: ${id}, channel.id: ${channel.id}, channel.state: ${channel.state()}")
                    processCompletedSends() //OP_Read 등록. MUTED_AND_RESPONSE_PENDING->muted->not_muted
                    //println(s"4 ${header.apiKey} Thread id: ${id}, channel.id: ${channel.id}, channel.state: ${channel.state()}")
                  }
                  this.response = null

                }
                
                
              }
            }
          case None =>
            // This should never happen since completed receives are processed immediately after `poll()`
            throw new IllegalStateException(s"Channel ${receive.source} removed from selector before processing completed receive")
        }
      } catch {
        // note that even though we got an exception, we can assume that receive.source is valid.
        // Issues with constructing a valid receive object were handled earlier
        case e: Throwable =>
          processChannelException(receive.source, s"Exception while processing request from ${receive.source}", e)
      }
    }
    selector.clearCompletedReceives() //한번에 삭제 
  }
  //여기까지 

  private def processCompletedReceives(): Unit = {
    //hg! OPS 출력
    val now = time.nanoseconds()
    //if (now - lastCheckedTimeNanos >= 1000000000L && total_message>=100){ 
    // if (now - lastCheckedTimeNanos >= 1000000000L && channelRequestCount.nonEmpty ){ //100ms 간격으로 출력 
      //println(channelRequestCount.map { case (ids, (count, totalBytes)) => s"${id}: [$ids]: $count"}.mkString("\n"))
      // if (now - lastCheckedTimeNanos >= 5000000000L) { // 5초 이상 경과한 경우
      //   val newTestMessage = "new test"
      //   ChannelRequestLogger.logger.info(newTestMessage)  // 로그에 "new test" 출력
      // }

      // val logContent = channelRequestCount.map{
      //   case (ids, (channel, count)) => 
      //     val logMessage = s"${id}: [$ids]: $count ${channel.getAvgProcessTime}"
      //     channel.zeroGetSum
      //     logMessage
      // }.mkString("\n")
      // val finalLogMessage = s"${id}: [total$id]: $total_message 0"
      // ChannelRequestLogger.logger.info("\n" + logContent + "\n" + finalLogMessage)
      // //ChannelRequestLogger.logger.info("\n"+logContent)
      // // ChannelRequestLogger.logger.info(s"Total messages: $total_message") 
      // total_message = 0
      // channelRequestCount.clear()
      // lastCheckedTimeNanos = now
    // }

    selector.completedReceives.forEach { receive =>
      try {
        openOrClosingChannel(receive.source) match {
          case Some(channel) =>
            val header = parseRequestHeader(apiVersionManager, receive.payload)

            if (header.apiKey == ApiKeys.SASL_HANDSHAKE && channel.maybeBeginServerReauthentication(receive,
              () => time.nanoseconds()))
              trace(s"Begin re-authentication: $channel")
            else {
              val nowNanos = time.nanoseconds()
              if (channel.serverAuthenticationSessionExpired(nowNanos)) {
                // be sure to decrease connection count and drop any in-flight responses
                debug(s"Disconnecting expired channel: $channel : $header")
                close(channel.id)
                expiredConnectionsKilledCount.record(null, 1, 0)
              } else {
                val connectionId = receive.source
                val context = new RequestContext(header, connectionId, channel.socketAddress, Optional.of(channel.socketPort()),
                  channel.principal, listenerName, securityProtocol, channel.channelMetadataRegistry.clientInformation,
                  isPrivilegedListener, channel.principalSerde)

                val req = new RequestChannel.Request(processor = id, context = context,
                  startTimeNanos = nowNanos, memoryPool, receive.payload, requestChannel.metrics, None)

                rememberFirstClientIdAndDataRate(channel, header.clientId)

                //sh! OPS 측정 (Produce)
                val clientId = header.clientId
                if (header.apiKey == ApiKeys.PRODUCE) {
                  // 디버깅용 client별 카운터를 누적한다.
                  val (existingChannel, count) = channelRequestCount.getOrElse(clientId, (channel, 0)) // 기존 채널이 없으면 'channel'을 기본값으로 사용
                  channelRequestCount(clientId) = (existingChannel, count + 1)

                  // manager가 이 채널을 NT 관점에서 추적할 수 있도록 엔트리를 보장한다.
                  if (!selector.targetChannel.containsKey(channel.id())) {
                    selector.registerChannelInfo(channel.id())
                  }
                  // PRODUCE completedReceive가 실제로 처리되었음을 누적 카운터에 남긴다.
                  channel.pendingOps.incrementAndGet()
                  // 이번 poll cycle의 관측 대상이었다면 성공으로 판정해 flag=1을 기록한다.
                  if (awaitingProducePollChannels.remove(channel.id())) {
                    channel.pendingMigrationFlag.set(1)
                  }
                }

                total_message = total_message+1

                // KIP-511: ApiVersionsRequest is intercepted here to catch the client software name
                // and version. It is done here to avoid wiring things up to the api layer.
                if (header.apiKey == ApiKeys.API_VERSIONS) {
                  val apiVersionsRequest = req.body[ApiVersionsRequest]
                  if (apiVersionsRequest.isValid) {
                    channel.channelMetadataRegistry.registerClientInformation(new ClientInformation(
                      apiVersionsRequest.data.clientSoftwareName,
                      apiVersionsRequest.data.clientSoftwareVersion))
                  }
                }
                requestChannel.sendRequest(req)
                // 채널이 이 selector에 남아 있고 key가 유효할 때만 mute state machine을 진행한다.
                // owner 이동이나 close 직후 취소된 key에 대해 mute()를 호출하면 CancelledKeyException이 난다.
                muteIfChannelIsStillOwned(channel, connectionId)
              }
            }
          case None =>
            // This should never happen since completed receives are processed immediately after `poll()`
            throw new IllegalStateException(s"Channel ${receive.source} removed from selector before processing completed receive")
        }
      } catch {
        // note that even though we got an exception, we can assume that receive.source is valid.
        // Issues with constructing a valid receive object were handled earlier
        case e: Throwable =>
          processChannelException(receive.source, s"Exception while processing request from ${receive.source}", e)
      }
    }
    selector.clearCompletedReceives()
  }

  private def processCompletedSends(): Unit = {
    selector.completedSends.forEach { send =>
          //hg! 421check
          // if(Thread.currentThread().getName == "NewProcessor"){
          //     println(s"0 ${id}, in Completed")
          //   }
      try {
        val response = inflightResponses.remove(send.destinationId).getOrElse {
          throw new IllegalStateException(s"Send for ${send.destinationId} completed, but not in `inflightResponses`")
        }
        // Invoke send completion callback, and then update request metrics since there might be some
        // request metrics got updated during callback
        response.onComplete.foreach(onComplete => onComplete(send))

        updateRequestMetrics(response)

        // Try unmuting the channel. If there was no quota violation and the channel has not been throttled,
        // it will be unmuted immediately. If the channel has been throttled, it will unmuted only if the throttling
        // delay has already passed by now.
        if( response.request.header.apiKey == ApiKeys.API_VERSIONS &&
            requestChannel.staticClientMap.containsKey(response.request.header.clientId) && 
            Name != "NewProcessor" ){
          // sh!
          // println(s"Client ID: ${response.request.header.clientId}, Api Version: ${ApiKeys.API_VERSIONS}");
          //newProcessor에게 KafkaChannel 넘기기 & newProcessor에서 channel 받아서, 등록 후, mute 해제
          handleChannelMuteEvent(send.destinationId, ChannelMuteEvent.RESPONSE_SENT)

          //hg! api추가 
          val targetProcessor = dataPlaneAcceptor.getOrAndCreateProcessor(response.request.header.clientId)
          val reConnectionsQueue = targetProcessor.ReConnections
          openOrClosingChannel(send.destinationId).foreach { channel =>
              if (reConnectionsQueue.offer(channel)) {
                println(s"${id} Successfully added channel with id: ${send.destinationId} to reConnectionsQueue.")
              } else {
                println(s"Failed to add channel with id: ${send.destinationId} to reConnectionsQueue.")
              }
            }
          //selector에서 socketchannel 등록해제, KafkaChannel도 등록 해제
          selector.unRegisterChannel(send.destinationId)
        }
        // else{
        //   handleChannelMuteEvent(send.destinationId, ChannelMuteEvent.RESPONSE_SENT)
        //   tryUnmuteChannel(send.destinationId)
        // }


        //hg! migration
        // send 완료 사실을 mute state machine에 먼저 반영한다.
        handleChannelMuteEvent(send.destinationId, ChannelMuteEvent.RESPONSE_SENT)

        // migration/return 예약이 걸린 PRODUCE 채널은 unmute하지 않고 이동 대기 상태로 둔다.
        var skipUnmute = false

        if (response.request.header.apiKey == ApiKeys.PRODUCE) {
          // manager가 현재 owner selector에서 이 채널을 볼 수 있도록 추적 엔트리를 보장한다.
          if(!selector.targetChannel.containsKey(send.destinationId)){
            selector.registerChannelInfo(send.destinationId)
          }
          openOrClosingChannel(send.destinationId).foreach { channel =>
            val target = channel.target
            if (target == 1 || target == 2) {
              // 응답 경계가 끝났음을 manager에게 알려 안전한 이동 시점을 만든다.
              channel.muteFormove = 1
              skipUnmute = true
            }
          }
        }

        // // PRODUCE 여부와 무관하게 tryUnmuteChannel 은 실행하되 migration 상태면 skip
        if (!skipUnmute) {
          tryUnmuteChannel(send.destinationId)
          if (response.request.header.apiKey == ApiKeys.PRODUCE) {
            armProducePollDetectionIfUnmuted(send.destinationId)
          }
        }
        //여기까지 

        // handleChannelMuteEvent(send.destinationId, ChannelMuteEvent.RESPONSE_SENT)
        // tryUnmuteChannel(send.destinationId)

      } catch {
        case e: Throwable => processChannelException(send.destinationId,
          s"Exception while processing completed send to ${send.destinationId}", e)
      }
    }
    selector.clearCompletedSends()
  }

  private def updateRequestMetrics(response: RequestChannel.Response): Unit = {
    val request = response.request
    val networkThreadTimeNanos = openOrClosingChannel(request.context.connectionId).fold(0L)(_.getAndResetNetworkThreadTimeNanos())
    request.updateRequestMetrics(networkThreadTimeNanos, response)
  }

  private def processDisconnected(): Unit = {
    selector.disconnected.keySet.forEach { connectionId =>
      try {
        openOrClosingChannel(connectionId).foreach(_.pendingMigrationFlag.set(0))
        clearProducePollDetection(connectionId)
        val remoteHost = ServerConnectionId.fromString(connectionId).orElseThrow { () =>
          throw new IllegalStateException(s"connectionId has unexpected format: $connectionId")
        }.remoteHost
        inflightResponses.remove(connectionId).foreach(updateRequestMetrics)
        // the channel has been closed by the selector but the quotas still need to be updated
        connectionQuotas.dec(listenerName, InetAddress.getByName(remoteHost))
        // Call listeners to notify for closed connection.
        connectionDisconnectListeners.foreach(listener => CoreUtils.swallow(() -> listener.onDisconnect(connectionId), this, Level.ERROR))
      } catch {
        case e: Throwable => processException(s"Exception while processing disconnection of $connectionId", e)
      }
    }
  }

  private def closeExcessConnections(): Unit = {
    if (connectionQuotas.maxConnectionsExceeded(listenerName)) {
      val channel = selector.lowestPriorityChannel()
      if (channel != null)
        close(channel.id)
    }
  }

  /**
   * Close the connection identified by `connectionId` and decrement the connection count.
   * The channel will be immediately removed from the selector's `channels` or `closingChannels`
   * and no further disconnect notifications will be sent for this channel by the selector.
   * If responses are pending for the channel, they are dropped and metrics is updated.
   * If the channel has already been removed from selector, no action is taken.
   */
  private def close(connectionId: String): Unit = {
    openOrClosingChannel(connectionId).foreach { channel =>
      debug(s"Closing selector connection $connectionId")
      channel.pendingMigrationFlag.set(0)
      clearProducePollDetection(connectionId)
      val address = channel.socketAddress
      if (address != null)
        connectionQuotas.dec(listenerName, address)
      selector.close(connectionId)
      // Call listeners to notify for closed connection.
      connectionDisconnectListeners.foreach(listener => CoreUtils.swallow(() -> listener.onDisconnect(connectionId), this, Level.ERROR))

      inflightResponses.remove(connectionId).foreach(response => updateRequestMetrics(response))
    }
  }

  /**
   * Queue up a new connection for reading
   */
  def accept(socketChannel: SocketChannel,
             mayBlock: Boolean,
             acceptorIdlePercentMeter: com.yammer.metrics.core.Meter): Boolean = {
    val accepted = {
      if (newConnections.offer(socketChannel))
        true
      else if (mayBlock) {
        val startNs = time.nanoseconds
        newConnections.put(socketChannel)
        acceptorIdlePercentMeter.mark(time.nanoseconds() - startNs)
        true
      } else
        false
    }
    if (accepted)
      wakeup()
    accepted
  }

  /**
   * Register any new connections that have been queued up. The number of connections processed
   * in each iteration is limited to ensure that traffic and connection close notifications of
   * existing channels are handled promptly.
   */
  //hg! new test 구분위한 변수 
  @volatile private var expStartMs: Long = 0L
  @volatile private var lastBucket: Long = -1L

  private def configureNewConnections(): Unit = {
    // //hg! D.T->N.T connection 
    // if(!ReConnections.isEmpty){
    //   configureReConnection()
    // }
    //여기까지 
    var connectionsProcessed = 0
    while (connectionsProcessed < connectionQueueSize && !newConnections.isEmpty) {
      val channel = newConnections.poll()
      try {
        debug(s"Processor $id listening to new connection from ${channel.socket.getRemoteSocketAddress}")
        selector.register(connectionId(channel.socket), channel)
        connectionsProcessed += 1

        //hg! new test 구분
        // === 인라인: 100초 단위로 "새 단계" 한 번만 로그 ===
        val nowMs = System.currentTimeMillis()
        if (expStartMs == 0L) expStartMs = nowMs
        val bucket = (nowMs - expStartMs) / 100000L  // 100초 단위 버킷
        if (bucket != lastBucket) {
          ChannelRequestLogger.logger.info(s"new test")
          lastBucket = bucket
        }
        // ===============================================

      } catch {
        // We explicitly catch all exceptions and close the socket to avoid a socket leak.
        case e: Throwable =>
          val remoteAddress = channel.socket.getRemoteSocketAddress
          // need to close the channel here to avoid a socket leak.
          connectionQuotas.closeChannel(this, listenerName, channel)
          processException(s"Processor $id closed connection from $remoteAddress", e)
      }
    }
  }

  //hg! ReConnection 함수 
  private def configureReConnection(): Unit = {
    var connectionsProcessed = 0
    while (connectionsProcessed < connectionQueueSize && !ReConnections.isEmpty) {
      val channel = ReConnections.poll()
      try {
        selector.reregister(channel)
        connectionsProcessed += 1
      } catch {
        // We explicitly catch all exceptions and close the socket to avoid a socket leak.
        case e: Throwable => 
          e.printStackTrace()  // 예외 상세 정보 출력
          println(s"Failed to reregister channel: ${e.getMessage}")
      }
    }
  }

  /**
   * Close the selector and all open connections
   */
  private def closeAll(): Unit = {
    while (!newConnections.isEmpty) {
      newConnections.poll().close()
    }
    selector.channels.forEach { channel =>
      close(channel.id)
    }
    selector.close()
    metricsGroup.removeMetric(IdlePercentMetricName, Map(NetworkProcessorMetricTag -> id.toString).asJava)
  }

  // 'protected` to allow override for testing
  protected[network] def connectionId(socket: Socket): String = {
    val connId = ServerConnectionId.generateConnectionId(socket, id, nextConnectionIndex)
    nextConnectionIndex = if (nextConnectionIndex == Int.MaxValue) 0 else nextConnectionIndex + 1
    connId
  }

  private[network] def enqueueResponse(response: RequestChannel.Response): Unit = {
    responseQueue.put(response)
    wakeup()
  }

  private def dequeueResponse(): RequestChannel.Response = {
    val response = responseQueue.poll()
    if (response != null)
      response.request.responseDequeueTimeNanos = Time.SYSTEM.nanoseconds
    response
  }

  private[network] def responseQueueSize = responseQueue.size

  // Only for testing
  private[network] def inflightResponseCount: Int = inflightResponses.size

  // Visible for testing
  // Only methods that are safe to call on a disconnected channel should be invoked on 'openOrClosingChannel'.
  private[network] def openOrClosingChannel(connectionId: String): Option[KafkaChannel] =
    Option(selector.channel(connectionId)).orElse(Option(selector.closingChannel(connectionId)))

  // Indicate the specified channel that the specified channel mute-related event has happened so that it can change its
  // mute state.
  private def handleChannelMuteEvent(connectionId: String, event: ChannelMuteEvent): Unit = {
    openOrClosingChannel(connectionId).foreach(c => c.handleChannelMuteEvent(event))
  }

  private def tryUnmuteChannel(connectionId: String): Unit = {
    openOrClosingChannel(connectionId).foreach(c => selector.unmute(c.id))
  }

  private def beginProducePollDetection(): Unit = {
    // 직전 response 처리에서 arm된 채널들을 이번 poll의 관측 대상으로 승격한다.
    val iterator = armedProducePollChannels.iterator()
    while (iterator.hasNext) {
      // connection id 단위로 순회하면서
      val connectionId = iterator.next()
      // 이번 poll에서 completedReceive가 오기를 기대하는 집합으로 옮기고
      awaitingProducePollChannels.add(connectionId)
      // armed 집합에서는 제거한다.
      armedProducePollChannels.remove(connectionId)
    }
  }

  private def finishProducePollDetection(): Unit = {
    // 이번 poll이 끝났는데도 아직 awaiting에 남아 있는 채널은
    // "unmute 이후 이번 cycle에서는 completedReceive가 없었다"는 뜻이다.
    val iterator = awaitingProducePollChannels.iterator()
    while (iterator.hasNext) {
      val connectionId = iterator.next()
      // 따라서 flag를 0으로 명시해 manager가 다음 tick에 miss를 보게 한다.
      openOrClosingChannel(connectionId).foreach(_.pendingMigrationFlag.set(0))
      // 이번 cycle의 관측은 종료되었으므로 awaiting에서도 제거한다.
      awaitingProducePollChannels.remove(connectionId)
    }
  }

  private def armProducePollDetectionIfUnmuted(connectionId: String): Unit = {
    openOrClosingChannel(connectionId).foreach { channel =>
      // manager가 이 채널의 owner/상태를 읽을 수 있도록 추적 엔트리를 보장한다.
      if (!selector.targetChannel.containsKey(connectionId)) {
        selector.registerChannelInfo(connectionId)
      }
      if (channel.target == 0 && channel.muteState() == ChannelMuteState.NOT_MUTED) {
        // 새 관측 cycle을 시작하기 직전에 flag를 0으로 초기화한다.
        // 이후 같은 cycle 안에서 completedReceive가 오면 1로 바뀌고,
        // 끝까지 안 오면 finishProducePollDetection이 0 상태를 유지한다.
        channel.pendingMigrationFlag.set(0)
        // 다음 beginProducePollDetection에서 awaiting 집합으로 승격될 수 있도록 armed에 넣는다.
        armedProducePollChannels.add(connectionId)
      }
    }
  }

  private[network] def clearProducePollDetection(connectionId: String): Unit = {
    // owner 전이, disconnect, close 시에는 관측 집합만 비워서
    // 이전 owner가 들고 있던 cycle 상태가 새 owner로 새지 않게 한다.
    armedProducePollChannels.remove(connectionId)
    awaitingProducePollChannels.remove(connectionId)
  }

  /* For test usage */
  private[network] def channel(connectionId: String): Option[KafkaChannel] =
    Option(selector.channel(connectionId))

  def start(): Unit = {
    if (!started.getAndSet(true)) {
      thread.start()
    }
  }

  /**
   * Wakeup the thread for selection.
   */
  def wakeup(): Unit = selector.wakeup()

  def beginShutdown(): Unit = {
    if (shouldRun.getAndSet(false)) {
      wakeup()
    }
  }

  def close(): Unit = {
    try {
      beginShutdown()
      thread.join()
      if (!started.get) {
        CoreUtils.swallow(closeAll(), this, Level.ERROR)
      }
    } finally {
      metricsGroup.removeMetric("IdlePercent", Map("networkProcessor" -> id.toString).asJava)
      metrics.removeMetric(expiredConnectionsKilledCountMetricName)
    }
  }
}

class ConnectionQuotas(config: KafkaConfig, time: Time, metrics: Metrics) extends Logging with AutoCloseable {

  @volatile private var defaultMaxConnectionsPerIp: Int = config.maxConnectionsPerIp
  @volatile private var maxConnectionsPerIpOverrides = config.maxConnectionsPerIpOverrides.map { case (host, count) => (InetAddress.getByName(host), count) }
  @volatile private var brokerMaxConnections = config.maxConnections
  private val interBrokerListenerName = config.interBrokerListenerName
  private val counts = mutable.Map[InetAddress, Int]()

  // Listener counts and configs are synchronized on `counts`
  private val listenerCounts = mutable.Map[ListenerName, Int]()
  private[network] val maxConnectionsPerListener = mutable.Map[ListenerName, ListenerConnectionQuota]()
  @volatile private var totalCount = 0
  // updates to defaultConnectionRatePerIp or connectionRatePerIp must be synchronized on `counts`
  @volatile private var defaultConnectionRatePerIp = QuotaConfig.IP_CONNECTION_RATE_DEFAULT.intValue()
  private val connectionRatePerIp = new ConcurrentHashMap[InetAddress, Int]()
  // sensor that tracks broker-wide connection creation rate and limit (quota)
  private val brokerConnectionRateSensor = getOrCreateConnectionRateQuotaSensor(config.maxConnectionCreationRate, ConnectionQuotaEntity.brokerQuotaEntity())
  private val maxThrottleTimeMs = TimeUnit.SECONDS.toMillis(config.quotaConfig.quotaWindowSizeSeconds.toLong)

  def inc(listenerName: ListenerName, address: InetAddress, acceptorBlockedPercentMeter: com.yammer.metrics.core.Meter): Unit = {
    counts.synchronized {
      waitForConnectionSlot(listenerName, acceptorBlockedPercentMeter)

      recordIpConnectionMaybeThrottle(listenerName, address)
      val count = counts.getOrElseUpdate(address, 0)
      counts.put(address, count + 1)
      totalCount += 1
      if (listenerCounts.contains(listenerName)) {
        listenerCounts.put(listenerName, listenerCounts(listenerName) + 1)
      }
      val max = maxConnectionsPerIpOverrides.getOrElse(address, defaultMaxConnectionsPerIp)
      if (count >= max)
        throw new TooManyConnectionsException(address, max)
    }
  }

  private[network] def updateMaxConnectionsPerIp(maxConnectionsPerIp: Int): Unit = {
    defaultMaxConnectionsPerIp = maxConnectionsPerIp
  }

  private[network] def updateMaxConnectionsPerIpOverride(overrideQuotas: Map[String, Int]): Unit = {
    maxConnectionsPerIpOverrides = overrideQuotas.map { case (host, count) => (InetAddress.getByName(host), count) }
  }

  private[network] def updateBrokerMaxConnections(maxConnections: Int): Unit = {
    counts.synchronized {
      brokerMaxConnections = maxConnections
      counts.notifyAll()
    }
  }

  private[network] def updateBrokerMaxConnectionRate(maxConnectionRate: Int): Unit = {
    // if there is a connection waiting on the rate throttle delay, we will let it wait the original delay even if
    // the rate limit increases, because it is just one connection per listener and the code is simpler that way
    updateConnectionRateQuota(maxConnectionRate, ConnectionQuotaEntity.brokerQuotaEntity())
  }

  /**
   * Update the connection rate quota for a given IP and updates quota configs for updated IPs.
   * If an IP is given, metric config will be updated only for the given IP, otherwise
   * all metric configs will be checked and updated if required.
   *
   * @param ip ip to update or default if None
   * @param maxConnectionRate new connection rate, or resets entity to default if None
   */
  def updateIpConnectionRateQuota(ip: Option[InetAddress], maxConnectionRate: Option[Int]): Unit = synchronized {
    def isIpConnectionRateMetric(metricName: MetricName) = {
      metricName.name == ConnectionQuotaEntity.CONNECTION_RATE_METRIC_NAME &&
      metricName.group == MetricsGroup &&
      metricName.tags.containsKey(ConnectionQuotaEntity.IP_METRIC_TAG)
    }

    def shouldUpdateQuota(metric: KafkaMetric, quotaLimit: Int) = {
      quotaLimit != metric.config.quota.bound
    }

    ip match {
      case Some(address) =>
        // synchronize on counts to ensure reading an IP connection rate quota and creating a quota config is atomic
        counts.synchronized {
          maxConnectionRate match {
            case Some(rate) =>
              info(s"Updating max connection rate override for $address to $rate")
              connectionRatePerIp.put(address, rate)
            case None =>
              info(s"Removing max connection rate override for $address")
              connectionRatePerIp.remove(address)
          }
        }
        updateConnectionRateQuota(connectionRateForIp(address), ConnectionQuotaEntity.ipQuotaEntity(address))
      case None =>
        // synchronize on counts to ensure reading an IP connection rate quota and creating a quota config is atomic
        counts.synchronized {
          defaultConnectionRatePerIp = maxConnectionRate.getOrElse(QuotaConfig.IP_CONNECTION_RATE_DEFAULT.intValue())
        }
        info(s"Updated default max IP connection rate to $defaultConnectionRatePerIp")
        metrics.metrics.forEach { (metricName, metric) =>
          if (isIpConnectionRateMetric(metricName)) {
            val quota = connectionRateForIp(InetAddress.getByName(metricName.tags.get(ConnectionQuotaEntity.IP_METRIC_TAG)))
            if (shouldUpdateQuota(metric, quota)) {
              debug(s"Updating existing connection rate quota config for ${metricName.tags} to $quota")
              metric.config(rateQuotaMetricConfig(quota))
            }
          }
        }
    }
  }

  // Visible for testing
  def connectionRateForIp(ip: InetAddress): Int = {
    connectionRatePerIp.getOrDefault(ip, defaultConnectionRatePerIp)
  }

  private[network] def addListener(config: KafkaConfig, listenerName: ListenerName): Unit = {
    counts.synchronized {
      if (!maxConnectionsPerListener.contains(listenerName)) {
        val newListenerQuota = new ListenerConnectionQuota(counts, listenerName)
        maxConnectionsPerListener.put(listenerName, newListenerQuota)
        listenerCounts.put(listenerName, 0)
        config.addReconfigurable(newListenerQuota)
        newListenerQuota.configure(config.valuesWithPrefixOverride(listenerName.configPrefix))
      }
      counts.notifyAll()
    }
  }

  private[network] def removeListener(config: KafkaConfig, listenerName: ListenerName): Unit = {
    counts.synchronized {
      maxConnectionsPerListener.remove(listenerName).foreach { listenerQuota =>
        listenerCounts.remove(listenerName)
        // once listener is removed from maxConnectionsPerListener, no metrics will be recorded into listener's sensor
        // so it is safe to remove sensor here
        listenerQuota.close()
        counts.notifyAll() // wake up any waiting acceptors to close cleanly
        config.removeReconfigurable(listenerQuota)
      }
    }
  }

  def dec(listenerName: ListenerName, address: InetAddress): Unit = {
    counts.synchronized {
      val count = counts.getOrElse(address,
        throw new IllegalArgumentException(s"Attempted to decrease connection count for address with no connections, address: $address"))
      if (count == 1)
        counts.remove(address)
      else
        counts.put(address, count - 1)

      if (totalCount <= 0)
        error(s"Attempted to decrease total connection count for broker with no connections")
      totalCount -= 1

      if (maxConnectionsPerListener.contains(listenerName)) {
        val listenerCount = listenerCounts(listenerName)
        if (listenerCount == 0)
          error(s"Attempted to decrease connection count for listener $listenerName with no connections")
        else
          listenerCounts.put(listenerName, listenerCount - 1)
      }
      counts.notifyAll() // wake up any acceptors waiting to process a new connection since listener connection limit was reached
    }
  }

  def get(address: InetAddress): Int = counts.synchronized {
    counts.getOrElse(address, 0)
  }

  private def waitForConnectionSlot(listenerName: ListenerName,
                                    acceptorBlockedPercentMeter: com.yammer.metrics.core.Meter): Unit = {
    counts.synchronized {
      val startThrottleTimeMs = time.milliseconds
      val throttleTimeMs = math.max(recordConnectionAndGetThrottleTimeMs(listenerName, startThrottleTimeMs), 0)

      if (throttleTimeMs > 0 || !connectionSlotAvailable(listenerName)) {
        val startNs = time.nanoseconds
        val endThrottleTimeMs = startThrottleTimeMs + throttleTimeMs
        var remainingThrottleTimeMs = throttleTimeMs
        do {
          counts.wait(remainingThrottleTimeMs)
          remainingThrottleTimeMs = math.max(endThrottleTimeMs - time.milliseconds, 0)
        } while (remainingThrottleTimeMs > 0 || !connectionSlotAvailable(listenerName))
        acceptorBlockedPercentMeter.mark(time.nanoseconds - startNs)
      }
    }
  }

  // This is invoked in every poll iteration and we close one LRU connection in an iteration
  // if necessary
  def maxConnectionsExceeded(listenerName: ListenerName): Boolean = {
    totalCount > brokerMaxConnections && !protectedListener(listenerName)
  }

  private def connectionSlotAvailable(listenerName: ListenerName): Boolean = {
    if (listenerCounts(listenerName) >= maxListenerConnections(listenerName))
      false
    else if (protectedListener(listenerName))
      true
    else
      totalCount < brokerMaxConnections
  }

  private def protectedListener(listenerName: ListenerName): Boolean =
    interBrokerListenerName == listenerName && listenerCounts.size > 1

  private def maxListenerConnections(listenerName: ListenerName): Int =
    maxConnectionsPerListener.get(listenerName).map(_.maxConnections).getOrElse(Int.MaxValue)

  /**
   * Calculates the delay needed to bring the observed connection creation rate to listener-level limit or to broker-wide
   * limit, whichever the longest. The delay is capped to the quota window size defined by QuotaWindowSizeSecondsProp
   *
   * @param listenerName listener for which calculate the delay
   * @param timeMs current time in milliseconds
   * @return delay in milliseconds
   */
  private def recordConnectionAndGetThrottleTimeMs(listenerName: ListenerName, timeMs: Long): Long = {
    def recordAndGetListenerThrottleTime(minThrottleTimeMs: Int): Int = {
      maxConnectionsPerListener
        .get(listenerName)
        .map { listenerQuota =>
          val listenerThrottleTimeMs = recordAndGetThrottleTimeMs(listenerQuota.connectionRateSensor, timeMs)
          val throttleTimeMs = math.max(minThrottleTimeMs, listenerThrottleTimeMs)
          // record throttle time due to hitting connection rate quota
          if (throttleTimeMs > 0) {
            listenerQuota.listenerConnectionRateThrottleSensor.record(throttleTimeMs.toDouble, timeMs)
          }
          throttleTimeMs
        }
        .getOrElse(0)
    }

    if (protectedListener(listenerName)) {
      recordAndGetListenerThrottleTime(0)
    } else {
      val brokerThrottleTimeMs = recordAndGetThrottleTimeMs(brokerConnectionRateSensor, timeMs)
      recordAndGetListenerThrottleTime(brokerThrottleTimeMs)
    }
  }

  /**
   * Record IP throttle time on the corresponding listener. To avoid over-recording listener/broker connection rate, we
   * also un-record the listener and broker connection if the IP gets throttled.
   *
   * @param listenerName listener to un-record connection
   * @param throttleMs IP throttle time to record for listener
   * @param timeMs current time in milliseconds
   */
  private def updateListenerMetrics(listenerName: ListenerName, throttleMs: Long, timeMs: Long): Unit = {
    if (!protectedListener(listenerName)) {
      brokerConnectionRateSensor.record(-1.0, timeMs, false)
    }
    maxConnectionsPerListener
      .get(listenerName)
      .foreach { listenerQuota =>
        listenerQuota.ipConnectionRateThrottleSensor.record(throttleMs.toDouble, timeMs)
        listenerQuota.connectionRateSensor.record(-1.0, timeMs, false)
      }
  }

  /**
   * Calculates the delay needed to bring the observed connection creation rate to the IP limit.
   * If the connection would cause an IP quota violation, un-record the connection for both IP,
   * listener, and broker connection rate and throw a ConnectionThrottledException. Calls to
   * this function must be performed with the counts lock to ensure that reading the IP
   * connection rate quota and creating the sensor's metric config is atomic.
   *
   * @param listenerName listener to unrecord connection if throttled
   * @param address ip address to record connection
   */
  private def recordIpConnectionMaybeThrottle(listenerName: ListenerName, address: InetAddress): Unit = {
    val connectionRateQuota = connectionRateForIp(address)
    val quotaEnabled = connectionRateQuota != QuotaConfig.IP_CONNECTION_RATE_DEFAULT
    if (quotaEnabled) {
      val sensor = getOrCreateConnectionRateQuotaSensor(connectionRateQuota, ConnectionQuotaEntity.ipQuotaEntity(address))
      val timeMs = time.milliseconds
      val throttleMs = recordAndGetThrottleTimeMs(sensor, timeMs)
      if (throttleMs > 0) {
        trace(s"Throttling $address for $throttleMs ms")
        // unrecord the connection since we won't accept the connection
        sensor.record(-1.0, timeMs, false)
        updateListenerMetrics(listenerName, throttleMs, timeMs)
        throw new ConnectionThrottledException(address, timeMs, throttleMs)
      }
    }
  }

  /**
   * Records a new connection into a given connection acceptance rate sensor 'sensor' and returns throttle time
   * in milliseconds if quota got violated
   * @param sensor sensor to record connection
   * @param timeMs current time in milliseconds
   * @return throttle time in milliseconds if quota got violated, otherwise 0
   */
  private def recordAndGetThrottleTimeMs(sensor: Sensor, timeMs: Long): Int = {
    try {
      sensor.record(1.0, timeMs)
      0
    } catch {
      case e: QuotaViolationException =>
        val throttleTimeMs = QuotaUtils.boundedThrottleTime(e, maxThrottleTimeMs, timeMs).toInt
        debug(s"Quota violated for sensor (${sensor.name}). Delay time: $throttleTimeMs ms")
        throttleTimeMs
    }
  }

  /**
   * Creates sensor for tracking the connection creation rate and corresponding connection rate quota for a given
   * listener or broker-wide, if listener is not provided.
   * @param quotaLimit connection creation rate quota
   * @param connectionQuotaEntity entity to create the sensor for
   */
  private def getOrCreateConnectionRateQuotaSensor(quotaLimit: Int, connectionQuotaEntity: ConnectionQuotaEntity): Sensor = {
    Option(metrics.getSensor(connectionQuotaEntity.sensorName)).getOrElse {
      val sensor = metrics.sensor(
        connectionQuotaEntity.sensorName,
        rateQuotaMetricConfig(quotaLimit),
        connectionQuotaEntity.sensorExpiration
      )
      sensor.add(connectionRateMetricName(connectionQuotaEntity), new Rate, null)
      sensor
    }
  }

  /**
   * Updates quota configuration for a given connection quota entity
   */
  private def updateConnectionRateQuota(quotaLimit: Int, connectionQuotaEntity: ConnectionQuotaEntity): Unit = {
    Option(metrics.metric(connectionRateMetricName(connectionQuotaEntity))).foreach { metric =>
      metric.config(rateQuotaMetricConfig(quotaLimit))
      info(s"Updated ${connectionQuotaEntity.metricName} max connection creation rate to $quotaLimit")
    }
  }

  private def connectionRateMetricName(connectionQuotaEntity: ConnectionQuotaEntity): MetricName = {
    metrics.metricName(
      connectionQuotaEntity.metricName,
      MetricsGroup,
      s"Tracking rate of accepting new connections (per second)",
      connectionQuotaEntity.metricTags)
  }

  private def rateQuotaMetricConfig(quotaLimit: Int): MetricConfig = {
    new MetricConfig()
      .timeWindow(config.quotaConfig.quotaWindowSizeSeconds.toLong, TimeUnit.SECONDS)
      .samples(config.quotaConfig.numQuotaSamples)
      .quota(new Quota(quotaLimit, true))
  }

  def close(): Unit = {
    metrics.removeSensor(brokerConnectionRateSensor.name)
    maxConnectionsPerListener.values.foreach(_.close())
  }

  class ListenerConnectionQuota(lock: Object, listener: ListenerName) extends ListenerReconfigurable with AutoCloseable {
    @volatile private var _maxConnections = Int.MaxValue
    private[network] val connectionRateSensor = getOrCreateConnectionRateQuotaSensor(Int.MaxValue, ConnectionQuotaEntity.listenerQuotaEntity(listener.value))
    private[network] val listenerConnectionRateThrottleSensor = createConnectionRateThrottleSensor(ConnectionQuotaEntity.LISTENER_THROTTLE_PREFIX)
    private[network] val ipConnectionRateThrottleSensor = createConnectionRateThrottleSensor(ConnectionQuotaEntity.IP_THROTTLE_PREFIX)

    def maxConnections: Int = _maxConnections

    override def listenerName(): ListenerName = listener

    override def configure(configs: util.Map[String, _]): Unit = {
      _maxConnections = maxConnections(configs)
      updateConnectionRateQuota(maxConnectionCreationRate(configs), ConnectionQuotaEntity.listenerQuotaEntity(listener.value))
    }

    override def reconfigurableConfigs(): util.Set[String] = {
      SocketServer.ListenerReconfigurableConfigs.asJava
    }

    override def validateReconfiguration(configs: util.Map[String, _]): Unit = {
      val value = maxConnections(configs)
      if (value <= 0)
        throw new ConfigException(s"Invalid ${SocketServerConfigs.MAX_CONNECTIONS_CONFIG} $value")

      val rate = maxConnectionCreationRate(configs)
      if (rate <= 0)
        throw new ConfigException(s"Invalid ${SocketServerConfigs.MAX_CONNECTION_CREATION_RATE_CONFIG} $rate")
    }

    override def reconfigure(configs: util.Map[String, _]): Unit = {
      lock.synchronized {
        _maxConnections = maxConnections(configs)
        updateConnectionRateQuota(maxConnectionCreationRate(configs), ConnectionQuotaEntity.listenerQuotaEntity(listener.value))
        lock.notifyAll()
      }
    }

    def close(): Unit = {
      metrics.removeSensor(connectionRateSensor.name)
      metrics.removeSensor(listenerConnectionRateThrottleSensor.name)
      metrics.removeSensor(ipConnectionRateThrottleSensor.name)
    }

    private def maxConnections(configs: util.Map[String, _]): Int = {
      Option(configs.get(SocketServerConfigs.MAX_CONNECTIONS_CONFIG)).map(_.toString.toInt).getOrElse(Int.MaxValue)
    }

    private def maxConnectionCreationRate(configs: util.Map[String, _]): Int = {
      Option(configs.get(SocketServerConfigs.MAX_CONNECTION_CREATION_RATE_CONFIG)).map(_.toString.toInt).getOrElse(Int.MaxValue)
    }

    /**
     * Creates sensor for tracking the average throttle time on this listener due to hitting broker/listener connection
     * rate or IP connection rate quota. The average is out of all throttle times > 0, which is consistent with the
     * bandwidth and request quota throttle time metrics.
     */
    private def createConnectionRateThrottleSensor(throttlePrefix: String): Sensor = {
      val sensor = metrics.sensor(s"${throttlePrefix}ConnectionRateThrottleTime-${listener.value}")
      val metricName = metrics.metricName(s"${throttlePrefix}connection-accept-throttle-time",
        MetricsGroup,
        "Tracking average throttle-time, out of non-zero throttle times, per listener",
        Map(ListenerMetricTag -> listener.value).asJava)
      sensor.add(metricName, new Avg)
      sensor
    }
  }

  /**
   * Close `channel` and decrement the connection count.
   */
  def closeChannel(log: Logging, listenerName: ListenerName, channel: SocketChannel): Unit = {
    if (channel != null) {
      log.debug(s"Closing connection from ${channel.socket.getRemoteSocketAddress}")
      dec(listenerName, channel.socket.getInetAddress)
      closeSocket(channel)
    }
  }

}

//hg! Manager class
/**
 * NT(Network Thread)에서 바쁜 채널을 감지해 DT(Dedicate Thread)로 옮기고,
 * 부하가 줄어들면 다시 원래 NT로 되돌리는 관리 스레드다.
 *
 * 판정 기준
 * - manager가 유지하는 `sumF == detectionWindowSize`이면 최근 N개 구간 동안 계속 바빴다고 본다.
 * - DT로 옮긴 뒤 barrier가 끝난 상태에서 `dtAvgOps < returnThroughput`가 연속 N번 유지되면 원래 NT로 복귀시킨다.
 *
 * 이동 방식
 * - 실제 이동은 즉시 하지 않고 `channel.target`, `channel.muteFormove` 신호를 통해
 *   응답 전송이 끝난 안전한 시점에 `reregister`로 수행한다.
 */
class DedicateManager(networkProcessors: ArrayBuffer[Processor], dedicateProcessors: ArrayBuffer[Processor]) {

  // detector 스레드의 메인 루프 종료 여부를 제어하는 플래그다.
  // 별도 스레드에서 읽기 때문에 `@volatile`로 선언해 가시성을 보장한다.
  @volatile private var isRunning = true

  // 한 번의 감지 루프가 목표로 하는 주기(ms)다.
  // 루프 마지막에서 실행 시간을 빼고 남은 시간만큼 sleep한다.
  private val tickIntervalMs = 10
  // 명목상 tick 길이를 ns로도 들고 있다.
  // 첫 tick에는 이전 관측 시각이 없으므로 이 값을 초기 경과시간으로 사용한다.
  private val tickIntervalNs = tickIntervalMs.toLong * 1_000_000L
  // migration 또는 return이 실제로 일어난 뒤, 다음 변화까지 강제로 쉬는 tick 수다.
  // 한 번 변화가 발생하면 이후 10 tick 동안은 새 이동을 시작하지 않는다.
  private val postChangeCooldownTicks = 10
  // "계속 바빴다"를 판단할 때 사용하는 윈도우 크기다.
  // flag 판단에만 이 크기를 그대로 사용한다.
  private val detectionWindowSize = 10
  // NT/DT ops는 모두 더 긴 100칸 창으로 평균과 최대를 계산한다.
  private val ntOpsWindowSize = 100
  // 로그에는 기존과 동일하게 최근 10칸만 출력한다.
  private val displayedOpsWindowSize = 10
  // 실시간 상태 로그를 몇 tick마다 한 번 출력할지 정한다.
  // 1이면 매 tick, 10이면 10번째 tick마다 한 번 출력한다.
  private val logEveryNTicks = 100
  // owner 전환 직후 바로 다시 반대 방향 이동이 일어나지 않도록 막는 안정화 구간이다.
  private val dedicateReturnBarrierTicks = 100

  // 현재 broker에 생성된 DT의 총 개수다.
  // 이 값은 생성 시점에 고정되며, 루프마다 다시 계산하지 않는다.
  private val totalDedicateProcessorCount = dedicateProcessors.size
  // 아직 어떤 채널도 맡고 있지 않은 DT 집합이다.
  // migration이 성공하면 여기서 빠지고, return이 성공하면 다시 들어온다.
  private val idleDedicateProcessors = mutable.LinkedHashSet[Processor]() ++ dedicateProcessors
  // 현재 실제로 채널을 맡아 사용 중인 DT 수다.
  // 위의 idle 집합과 함께 상태를 이중으로 들고 있어 빠르게 판단할 수 있게 한다.
  private var busyDedicateProcessorCount = 0

  // 각 NT가 자기 selector 내부에서 관리하는 `targetChannel` 맵을 가리킨다.
  // DedicateManager는 이 맵을 읽어서 NT에 붙어 있는 채널들의 최근 부하 상태를 본다.
  private val channelInfoByNetworkProcessor =
    new mutable.HashMap[Processor, java.util.Map[String, KSelector.ChannelInfo]]()

  // 모든 NT에 대해 "이 NT가 보고 있는 ChannelInfo 맵"을 한 번 등록해 둔다.
  // 이후에는 이 참조를 통해 실시간 상태를 읽는다.
  networkProcessors.foreach { networkProcessor =>
    channelInfoByNetworkProcessor.put(networkProcessor, networkProcessor.selector.targetChannel)
  }

  // 실제 감지/이동 로직은 별도 스레드에서 돈다.
  // acceptor/processor 스레드와 분리해서 migration 판단만 전담한다.
  private val migrationDetectorThread = new Thread(new MigrationLoop(), "detector-migration")

  // 외부에서 manager를 시작할 때 호출된다.
  // detector 스레드만 기동하면 된다.
  def start(): Unit = {
    migrationDetectorThread.start()
  }

  // 외부 종료 요청 시 호출된다.
  // 루프 종료 플래그를 내리고, sleep 또는 대기 중인 detector를 깨운다.
  def shutdown(): Unit = {
    isRunning = false
    migrationDetectorThread.interrupt()
  }

  // 외부 종료 후 detector 스레드가 완전히 내려갈 때까지 기다린다.
  def awaitShutdown(): Unit = {
    migrationDetectorThread.join()
  }

  // 지금 당장 migration에 사용할 수 있는 DT가 남아 있는지 확인한다.
  // 개수 카운터와 idle 집합을 둘 다 확인해 내부 상태가 일치하는지 함께 본다.
  private def hasIdleDedicateProcessor: Boolean = {
    busyDedicateProcessorCount < totalDedicateProcessorCount && idleDedicateProcessors.nonEmpty
  }

  // 특정 DT를 "사용 중" 상태로 바꾼다.
  // idle 집합에서 실제로 제거된 경우에만 busy 카운터를 증가시킨다.
  private def markDedicateProcessorBusy(dedicateProcessor: Processor): Unit = {
    val removed = idleDedicateProcessors.remove(dedicateProcessor)
    if (removed) busyDedicateProcessorCount += 1
  }

  // 특정 DT를 다시 "유휴" 상태로 되돌린다.
  // 이미 idle 집합에 있던 DT면 중복 삽입만 피하고 busy 카운터는 건드리지 않는다.
  private def markDedicateProcessorIdle(dedicateProcessor: Processor): Unit = {
    val added = !idleDedicateProcessors.contains(dedicateProcessor)
    idleDedicateProcessors += dedicateProcessor
    if (added && busyDedicateProcessorCount > 0) busyDedicateProcessorCount -= 1
  }

  // 실제 migration/return 판단과 실행을 담당하는 내부 루프다.
  private class MigrationLoop extends Runnable {

    // "현재 DT에 올라가 있는 채널 -> 그 채널을 맡은 DT" 매핑이다.
    // return 시 어떤 DT에서 빼와야 하는지 찾을 때 사용한다.
    private val dedicateProcessorByChannel = mutable.LinkedHashMap[KafkaChannel, Processor]()

    private class OpsWindowStats(windowSize: Int) {
      val values: Array[Int] = Array.fill(windowSize)(0)
      // 각 ops 샘플이 대표하는 실제 경과시간(ns)을 함께 저장한다.
      // 처리량 계산 시 고정 tick 값 대신 이 누적 시간을 사용해 오차를 줄인다.
      val elapsedNanos: Array[Long] = Array.fill(windowSize)(0L)
      var index = 0
      var sum = 0
      var elapsedNanosSum = 0L
      var filled = 0
      var avgOpsN = 0L
      var maxOps = 0L
      var lastSampledOps = 0
    }

    // manager가 직접 유지하는 채널별 통계다.
    // 채널이 NT/DT 사이를 오갈 때도 같은 KafkaChannel 기준으로 들고 있다가,
    // 실제 이동이 끝나는 시점에 residency별 윈도우를 reset한다.
    private class ManagedChannelStats {
      // 최근 N tick의 flag 샘플을 저장하는 원형 버퍼다.
      val flagWindow: Array[Int] = Array.fill(detectionWindowSize)(0)
      // NT는 최근 100 tick 창으로 avg/max를 계산한다.
      val ntOpsWindow = new OpsWindowStats(ntOpsWindowSize)
      // DT도 NT와 동일하게 최근 100 tick 창으로 avg/max를 계산한다.
      val dtOpsWindow = new OpsWindowStats(ntOpsWindowSize)
      // 다음 flag 샘플이 들어갈 위치다.
      var flagWindowIndex = 0
      // flagWindow의 합이다. migration 판단에 직접 사용한다.
      var sumF = 0
      // owner 전환 직후 재평가를 잠시 금지하는 카운터다.
      // DT에 있을 때는 조기 return을 막고, NT로 복귀한 직후에는 재-migration을 막는다.
      var startBarrierCnt = 0
      // return 기준선이다. DT 진입 직전 NT 평균 처리량을 저장한다.
      var returnThroughput = 0L
      // DT에 있는 동안 return 조건이 연속으로 만족된 횟수다.
      // barrier가 남아 있거나 조건이 한 번이라도 깨지면 다시 0으로 초기화한다.
      var consecutiveReturnDetections = 0
      // 마지막으로 읽은 flag 샘플이다. 로그와 디버깅에 사용한다.
      var lastSampledFlag = 0
      // manager가 마지막 tick에 읽은 누적 ops counter 값이다.
      // 이번 tick에는 현재 누적값과의 차이만큼만 ops로 본다.
      var lastObservedOpsCounter = 0
      // 최근 owner 전환 경계 정보다.
      // 서비스 throughput 로그에서 전환 시점의 끊김을 설명하는 용도로만 사용한다.
      var lastBoundaryType = 0
      var lastBoundaryFromOps = 0L
      var lastBoundaryToOps = 0L
      // 바운더리 정보는 다음 서비스 로그에서 한 번만 출력하고 지운다.
      var hasPendingBoundaryLog = false
    }

    // 현재 manager가 추적 중인 채널별 통계다.
    // 입력값은 KafkaChannel의 atomic 필드를 읽기만 하고,
    // 집계 결과와 마지막 관측 카운터는 여기서만 변경한다.
    private val managedStatsByChannel = mutable.LinkedHashMap[KafkaChannel, ManagedChannelStats]()

    // 마지막 migration/return이 끝난 뒤 남아 있는 cooldown tick 수다.
    // 0보다 크면 이 tick에서는 새 migration/return을 실행하지 않는다.
    private var remainingCooldownTicks = 0
    // 현재까지 지난 tick 수다. 로그 출력 주기를 맞출 때 사용한다.
    private var tickCount = 0L
    // 직전 통계를 반영했던 tick 시작 시각이다.
    // 실제 tick 간 경과시간을 계산해 서비스 처리량 환산 오차를 줄이는 데 사용한다.
    private var lastStatsUpdateNs = -1L

    // detector 스레드의 메인 루프다.
    // 한 라운드마다 "입력 read/집계 -> cooldown 확인 -> return/migration 최대 1건 -> sleep" 순서로 돈다.
    override def run(): Unit = {
      while (isRunning) {
        try {
          // 이번 라운드 시작 시각이다.
          // 라운드 끝에서 목표 tick 주기를 맞출 때 사용한다.
          val loopStartNs = nanoTime()
          // 서비스 처리량은 명목상 10ms가 아니라 실제 tick 간 경과시간으로 환산한다.
          // 그래야 sleep/jitter 때문에 누적되는 오차를 줄일 수 있다.
          val sampleElapsedNs = nextSampleElapsedNs(loopStartNs)
          // 현재 tick 시점에 NT에 붙어 있는 채널들과 원래 NT owner를 수집한다.
          val currentNetworkChannels = collectCurrentNetworkChannels(sampleElapsedNs)
          // 더 이상 어떤 owner에도 속하지 않는 채널 통계는 정리한다.
          cleanupInactiveChannelStats(currentNetworkChannels)
          tickCount += 1
          if (tickCount % Math.max(1, logEveryNTicks) == 0) {
            logRealtimeServiceThroughput(currentNetworkChannels)
            // logRealtimeProcessorStates(currentNetworkChannels)
          }
          
          // 최근에 migration/return이 있었다면, 이번 tick에서는 새 변화를 일으키지 않는다.
          if (remainingCooldownTicks > 0) {
            remainingCooldownTicks -= 1
          } else {
            // 이미 예약된 migration/return이 있으면 그 예약을 먼저 끝낸다.
            val pendingMigrationCandidate = reservedMigrationChannel(currentNetworkChannels)
            val pendingReturnCandidate = reservedReturnChannel()

            if (pendingMigrationCandidate.nonEmpty) {
              if (migrateDT(pendingMigrationCandidate)) {
                remainingCooldownTicks = postChangeCooldownTicks
              }
            } else if (pendingReturnCandidate.nonEmpty) {
              if (returnNT(pendingReturnCandidate)) {
                remainingCooldownTicks = postChangeCooldownTicks
              }
            } else {
              // 새 예약은 migration 후보를 먼저 보고, 없을 때만 return 후보를 본다.
              val migrateCandidate = MigrationCandidate(currentNetworkChannels)
              if (migrateCandidate.nonEmpty) {
                if (migrateDT(migrateCandidate)) {
                  remainingCooldownTicks = postChangeCooldownTicks
                }
              } else {
                val returnCandidate = ReturnCandidate()
                if (returnCandidate.nonEmpty && returnNT(returnCandidate)) {
                  remainingCooldownTicks = postChangeCooldownTicks
                }
              }
            }
          }
          // 루프 전체 실행 시간을 반영해 다음 tick까지 쉰다.
          sleepToNextTick(loopStartNs)
        } catch {
          // shutdown 시 interrupt로 빠져나오는 경로다.
          case _: InterruptedException =>
        }
      }
    }

    // 현재 tick 시점에 NT selector들이 실제로 소유하고 있는 채널을 수집한다.
    // 이때 채널의 원래 NT id도 함께 최신화해서 return 시 원래 owner를 찾을 수 있게 한다.
    private def collectCurrentNetworkChannels(sampleElapsedNs: Long): mutable.LinkedHashMap[KafkaChannel, Processor] = {
      val currentNetworkChannels = mutable.LinkedHashMap[KafkaChannel, Processor]()
      val processorIterator = channelInfoByNetworkProcessor.iterator
      while (processorIterator.hasNext) {
        val (networkProcessor, channelInfoMap) = processorIterator.next()
        val channelIterator = channelInfoMap.entrySet().iterator()
        while (channelIterator.hasNext) {
          val channelInfoEntry = channelIterator.next()
          val channelInfo = channelInfoEntry.getValue
          val channel = channelInfo.channel
          if (Option(networkProcessor.selector.channel(channel.id())).contains(channel)) {
            channel.ntID = networkProcessor.id
            currentNetworkChannels.update(channel, networkProcessor)
          } else {
            channelInfoMap.remove(channelInfoEntry.getKey, channelInfo)
          }
        }
      }
      updateManagedChannelStats(currentNetworkChannels, sampleElapsedNs)
      currentNetworkChannels
    }

    // 직전 tick 이후 실제로 얼마나 시간이 흘렀는지 계산한다.
    // 처리량 환산은 이 실측값을 사용하고, 첫 tick만 명목상 주기를 사용한다.
    private def nextSampleElapsedNs(currentTickStartNs: Long): Long = {
      val elapsedNs =
        if (lastStatsUpdateNs < 0L) tickIntervalNs
        else Math.max(1L, currentTickStartNs - lastStatsUpdateNs)
      lastStatsUpdateNs = currentTickStartNs
      elapsedNs
    }

    // 채널별 manager 통계를 가져오거나 새로 만든다.
    private def managedStats(channel: KafkaChannel): ManagedChannelStats = {
      managedStatsByChannel.getOrElseUpdate(channel, {
        // 새로 추적을 시작하는 순간의 누적 ops를 기준점으로 저장한다.
        // 그래야 과거 누적치 전체가 첫 tick에 한꺼번에 반영되지 않는다.
        val stats = new ManagedChannelStats
        stats.lastObservedOpsCounter = channel.pendingOps.get()
        stats
      })
    }

    // flag 입력 1개를 10칸 윈도우에 반영한다.
    private def advanceFlagWindow(stats: ManagedChannelStats, sampledFlag: Int): Unit = {
      // 새 샘플을 넣고, 같은 칸의 과거 값을 빼서 합을 O(1)로 유지한다.
      stats.sumF += sampledFlag - stats.flagWindow(stats.flagWindowIndex)
      // 현재 칸을 새 flag 값으로 덮어쓴다.
      stats.flagWindow(stats.flagWindowIndex) = sampledFlag
      // 다음 tick이 쓸 칸으로 한 칸 전진한다.
      stats.flagWindowIndex = (stats.flagWindowIndex + 1) % detectionWindowSize
      // 로그 출력을 위해 마지막 샘플도 따로 남긴다.
      stats.lastSampledFlag = sampledFlag
    }

    // ops 입력 1개를 지정한 10칸 윈도우에 반영하고 avg/max를 갱신한다.
    private def advanceOpsWindow(window: OpsWindowStats, sampledOps: Int, sampleElapsedNs: Long): Unit = {
      val windowSize = window.values.length
      if (window.filled < windowSize) {
        // 아직 윈도우가 덜 찬 초기 구간이면 그냥 더해 나간다.
        window.sum += sampledOps
        window.values(window.index) = sampledOps
        window.elapsedNanos(window.index) = sampleElapsedNs
        window.elapsedNanosSum += sampleElapsedNs
        window.filled += 1
      } else {
        // 윈도우가 가득 찼으면 현재 칸의 과거 값을 빼고 새 값을 넣는다.
        window.sum += sampledOps - window.values(window.index)
        window.elapsedNanosSum += sampleElapsedNs - window.elapsedNanos(window.index)
        window.values(window.index) = sampledOps
        window.elapsedNanos(window.index) = sampleElapsedNs
      }
      // 다음 tick이 쓸 칸으로 이동한다.
      window.index = (window.index + 1) % windowSize
      // 초기 구간에서는 실제로 채워진 칸 수만큼만 나눠 평균을 만든다.
      window.avgOpsN =
        if (window.filled == 0) 0L
        else window.sum.toLong / window.filled

      // 최대값은 윈도우 크기가 작으므로 단순 순회로 계산한다.
      var maxOps = 0
      var index = 0
      while (index < window.filled) {
        maxOps = Math.max(maxOps, window.values(index))
        index += 1
      }
      window.maxOps = maxOps
      // 마지막 delta도 함께 저장한다.
      window.lastSampledOps = sampledOps
    }

    private def formatRecentOpsWindow(window: OpsWindowStats, recentSize: Int): String = {
      val count = Math.min(window.filled, recentSize)
      if (count == 0) {
        "[]"
      } else {
        val values = new Array[Int](count)
        val windowSize = window.values.length
        var sourceIndex = (window.index - count + windowSize) % windowSize
        var outputIndex = 0
        while (outputIndex < count) {
          values(outputIndex) = window.values(sourceIndex)
          sourceIndex = (sourceIndex + 1) % windowSize
          outputIndex += 1
        }
        values.mkString("[", ",", "]")
      }
    }

    private def resetOpsWindow(window: OpsWindowStats): Unit = {
      java.util.Arrays.fill(window.values, 0)
      java.util.Arrays.fill(window.elapsedNanos, 0L)
      window.index = 0
      window.sum = 0
      window.elapsedNanosSum = 0L
      window.filled = 0
      window.avgOpsN = 0L
      window.maxOps = 0L
      window.lastSampledOps = 0
    }

    // 최근 owner 전환 경계를 기록한다.
    // fromOps는 전환 직전 기존 owner window 합이고, toOps는 reset 직후 새 owner window 시작값이다.
    private def rememberBoundary(stats: ManagedChannelStats, boundaryType: Int, fromOps: Long, toOps: Long): Unit = {
      stats.lastBoundaryType = boundaryType
      stats.lastBoundaryFromOps = fromOps
      stats.lastBoundaryToOps = toOps
      stats.hasPendingBoundaryLog = true
    }

    private def formatBoundaryType(boundaryType: Int): String = {
      boundaryType match {
        case 1 => "NT->DT"
        case 2 => "DT->NT"
        case _ => "none"
      }
    }

    // 채널이 NT owner 위에 있을 때 사용할 윈도우 상태로 reset한다.
    private def resetStatsForNetwork(channel: KafkaChannel, stats: ManagedChannelStats, applyReturnBarrier: Boolean): Unit = {
      // NT로 돌아오면 migration용 판정 이력은 새로 시작한다.
      java.util.Arrays.fill(stats.flagWindow, 0)
      resetOpsWindow(stats.ntOpsWindow)
      resetOpsWindow(stats.dtOpsWindow)
      stats.flagWindowIndex = 0
      stats.sumF = 0
      // DT -> NT 복귀 직후에는 같은 길이의 barrier를 다시 걸어 곧바로 DT로 재이동하지 않게 한다.
      stats.startBarrierCnt =
        if (applyReturnBarrier) dedicateReturnBarrierTicks
        else 0
      stats.returnThroughput = 0L
      stats.consecutiveReturnDetections = 0
      stats.lastSampledFlag = 0
      // 누적 ops 기준점도 현재값으로 다시 맞춘다.
      stats.lastObservedOpsCounter = channel.pendingOps.get()
    }

    // 채널이 DT owner 위에 있을 때 사용할 윈도우 상태로 reset한다.
    // return 기준선은 migration 직전 NT 평균 처리량으로 고정한다.
    private def resetStatsForDedicate(channel: KafkaChannel, stats: ManagedChannelStats, returnThroughput: Long): Unit = {
      resetOpsWindow(stats.dtOpsWindow)
      // NT -> DT 직후에도 동일한 barrier를 걸어 조기 reclaim을 막는다.
      stats.startBarrierCnt = dedicateReturnBarrierTicks
      stats.returnThroughput = returnThroughput
      stats.consecutiveReturnDetections = 0
      stats.lastObservedOpsCounter = channel.pendingOps.get()
    }

    // owner processor가 기록해 둔 입력값을 읽기만 하고,
    // ops는 누적 카운터의 증가분만 manager 내부에서 계산해 윈도우에 반영한다.
    private def updateManagedChannelStats(currentNetworkChannels: mutable.Map[KafkaChannel, Processor], sampleElapsedNs: Long): Unit = {
      // 현재 tick에 실제로 살아 있는 NT/DT 채널 집합을 만든다.
      val activeChannels = mutable.LinkedHashSet[KafkaChannel]()
      currentNetworkChannels.keys.foreach(activeChannels += _)
      dedicateProcessorByChannel.keys.foreach(activeChannels += _)

      // 각 활성 채널에 대해 processor가 기록한 현재 상태를 읽어 manager 통계로 반영한다.
      val channelIterator = activeChannels.iterator
      while (channelIterator.hasNext) {
        val channel = channelIterator.next()
        val stats = managedStats(channel)
        // flag는 processor가 cycle마다 세팅한 현재 상태값을 그대로 읽는다.
        val sampledFlag = channel.pendingMigrationFlag.get()
        // ops는 누적 counter를 읽는다.
        val observedOpsCounter = channel.pendingOps.get()
        // 이번 tick의 ops는 "현재 누적값 - 지난 tick 누적값"으로 계산한다.
        val sampledOps =
          if (observedOpsCounter >= stats.lastObservedOpsCounter) {
            observedOpsCounter - stats.lastObservedOpsCounter
          } else {
            // counter가 예상치 못하게 줄어든 경우에는 현재값부터 다시 시작한다.
            observedOpsCounter
          }
        // 이번 tick의 기준점을 현재 누적값으로 갱신한다.
        stats.lastObservedOpsCounter = observedOpsCounter
        stats.lastSampledFlag = sampledFlag
        // barrier는 현재 owner가 NT든 DT든 tick마다 감소시킨다.
        if (stats.startBarrierCnt > 0) stats.startBarrierCnt -= 1

        if (dedicateProcessorByChannel.contains(channel)) {
          // DT 채널은 reclaim 판단용 ops 윈도우만 갱신한다.
          advanceOpsWindow(stats.dtOpsWindow, sampledOps, sampleElapsedNs)
          // barrier가 끝난 뒤에만 return 조건의 연속 충족 횟수를 센다.
          if (stats.startBarrierCnt <= 0 && stats.dtOpsWindow.avgOpsN < stats.returnThroughput) {
            if (stats.consecutiveReturnDetections < detectionWindowSize) {
              stats.consecutiveReturnDetections += 1
            }
          } else {
            stats.consecutiveReturnDetections = 0
          }
        } else {
          // NT 채널은 migration 판단을 위해 flag/ops 둘 다 갱신한다.
          // return 직후 barrier가 남아 있는 동안에는 후보 선정 단계에서 제외된다.
          advanceFlagWindow(stats, sampledFlag)
          advanceOpsWindow(stats.ntOpsWindow, sampledOps, sampleElapsedNs)
          // NT에 있을 때는 DT return 연속 감지 상태를 유지할 이유가 없다.
          stats.consecutiveReturnDetections = 0
        }
      }
    }

    // 현재 어떤 owner에도 속하지 않고 pending 이동도 아닌 채널 통계는 정리한다.
    private def cleanupInactiveChannelStats(currentNetworkChannels: mutable.Map[KafkaChannel, Processor]): Unit = {
      val activeChannels = mutable.HashSet[KafkaChannel]()
      currentNetworkChannels.keys.foreach(activeChannels += _)
      dedicateProcessorByChannel.keys.foreach(activeChannels += _)

      val staleChannels = managedStatsByChannel.keysIterator.filterNot(activeChannels.contains).toArray
      var index = 0
      while (index < staleChannels.length) {
        managedStatsByChannel -= staleChannels(index)
        index += 1
      }
    }

    // 현재 NT들에서 migration 후보를 반환한다.
    // 최근 N tick 동안 flag가 유지
    private def MigrationCandidate(currentNetworkChannels: mutable.Map[KafkaChannel, Processor]): Option[KafkaChannel] = {
      var selectedChannel: KafkaChannel = null
      var selectedThroughput = Long.MinValue
      val channelIterator = currentNetworkChannels.keysIterator
      while (channelIterator.hasNext) {
        val channel = channelIterator.next()
        val stats = managedStats(channel)
        // 최근 N tick 내내 flag가 유지됐고, 재평가 barrier도 끝난 채널만 migration 후보가 된다.
        if (stats.startBarrierCnt <= 0 && stats.sumF == detectionWindowSize) {
          val throughput = stats.ntOpsWindow.avgOpsN
          // 우선순위가 가장 높은 후보 1개만 남긴다.
          if (selectedChannel == null || throughput >= selectedThroughput) {
            selectedChannel = channel
            selectedThroughput = throughput
          }
        }
      }
      Option(selectedChannel)
    }

    // DT에 이미 올라가 있는 채널 중 return 대상 채널을 수집한다.
    private def ReturnCandidate(): Option[KafkaChannel] = {
      val migrationIterator = dedicateProcessorByChannel.iterator
      while (migrationIterator.hasNext) {
        val (channel, dedicateProcessor) = migrationIterator.next()
        val statsOpt = managedStatsByChannel.get(channel)
        if (!selectorOwnsChannel(dedicateProcessor, channel) || statsOpt.isEmpty) {
          // selector ownership이나 통계가 사라졌다면 zombie로 보고 반환 대상으로 올린다.
          return Some(channel)
        } else {
          val stats = statsOpt.get
          // barrier가 끝났고, return 조건이 감지 횟수만큼 연속으로 유지된 채널만 return 대상으로 본다.
          if (stats.startBarrierCnt <= 0 && stats.consecutiveReturnDetections >= detectionWindowSize) {
            return Some(channel)
          }
        }
      }
      None
    }

    // `muteFormove` 신호가 없더라도 채널이 이미 유휴 상태면 이동을 허용한다.
    // response pending mute 상태가 아니고, 쓰고 있는 send도 없고, 읽을 버퍼도 없으면
    // 추가 응답 경계를 기다리지 않아도 안전하다고 본다.
    private def canMoveIdleChannel(channel: KafkaChannel): Boolean = {
      val muteState = channel.muteState()
      !channel.hasSend() &&
        !channel.hasBytesBuffered() &&
        muteState != ChannelMuteState.MUTED_AND_RESPONSE_PENDING &&
        muteState != ChannelMuteState.MUTED_AND_THROTTLED_AND_RESPONSE_PENDING
    }

    private def selectorOwnsChannel(processor: Processor, channel: KafkaChannel): Boolean = {
      Option(processor.selector.channel(channel.id())).contains(channel)
    }

    // channel에 기록된 원래 NT id로 현재 살아 있는 Processor를 찾는다.
    // id를 ArrayBuffer index로 취급하지 않고 실제 Processor.id와 비교해서 찾는다.
    private def findOriginalNetworkProcessor(channel: KafkaChannel): Option[Processor] = {
      networkProcessors.find(_.id == channel.ntID)
    }

    // `target` 값 자체를 예약 상태로 쓰므로 별도 pending 변수는 필요 없다.
    private def reservedMigrationChannel(currentNetworkChannels: mutable.Map[KafkaChannel, Processor]): Option[KafkaChannel] = {
      currentNetworkChannels.keysIterator.find(_.target == 1)
    }

    private def reservedReturnChannel(): Option[KafkaChannel] = {
      dedicateProcessorByChannel.keysIterator.find(_.target == 2)
    }

    // return도 migration과 동일하게 한 번에 채널 1개만 수행한다.
    private def returnNT(returnCandidate: Option[KafkaChannel]): Boolean = {
      // 고를 채널이 없으면 이번 tick에는 return이 없다.
      if (returnCandidate.isEmpty) return false

      val selectedChannel = returnCandidate.get
      // Processor에 "DT -> NT 이동 예정"임을 먼저 알린다.
      // 응답 전송이 끝나면 `muteFormove = 1`로 바뀐다.
      selectedChannel.target = 2

      // 이 채널을 맡고 있던 DT를 찾는다.
      val dedicateProcessorOpt = dedicateProcessorByChannel.get(selectedChannel)
      // DT selector가 아직 이 채널을 소유 중인지 확인한다.
      val selectorStillOwnsChannel =
        dedicateProcessorOpt.exists(selectorOwnsChannel(_, selectedChannel))

      // 이동 가능 조건:
      // 1. 기존의 `muteFormove` 신호가 온 경우
      // 2. DT selector에서 이미 채널이 사라진 경우
      // 3. 채널이 이미 유휴 상태여서 더 이상 response 경계를 기다릴 필요가 없는 경우
      val readyToReturn =
        selectedChannel.muteFormove == 1 ||
          !selectorStillOwnsChannel ||
          canMoveIdleChannel(selectedChannel)

      // 이번 tick에 아직 이동할 수 없으면 pending 상태만 유지하고 다음 tick에 다시 본다.
      if (!readyToReturn) return false

      // 이동 예약 상태를 해제한다.
      selectedChannel.target = 0
      selectedChannel.muteFormove = 0

      dedicateProcessorOpt match {
        case Some(dedicateProcessor) =>
          // 원래 NT를 찾아 되돌릴 준비를 한다.
          val networkProcessorOpt = findOriginalNetworkProcessor(selectedChannel)
          // old/new owner 양쪽의 produce 관측 집합에서 이 채널을 제거해
          // 이전 cycle 상태가 다음 owner로 섞이지 않게 한다.
          dedicateProcessor.clearProducePollDetection(selectedChannel.id())
          networkProcessorOpt.foreach(_.clearProducePollDetection(selectedChannel.id()))

          networkProcessorOpt match {
            case Some(networkProcessor) =>
              // DT selector가 여전히 이 채널을 소유 중이면 정상 재등록 순서를 탄다.
              if (selectorStillOwnsChannel) {
                val oldDedicateSelectionKey = selectedChannel.selectionKey()
                // 같은 KafkaChannel 객체를 원래 NT selector에 다시 붙인다.
                networkProcessor.selector.reregister(selectedChannel)
                // NT 쪽에서도 다시 부하 추적이 되도록 ChannelInfo를 생성한다.
                networkProcessor.selector.registerChannelInfo(selectedChannel.id())
                // selector가 poll 중이어도 재등록 사실을 빨리 보게 깨운다.
                networkProcessor.selector.wakeup()
                // DT selector에서는 이 채널을 제거한다.
                dedicateProcessor.selector.unRegisterChannelForMigration(selectedChannel.id(), oldDedicateSelectionKey)
                // 로컬 디버깅용 로그다.
                // println(s"d.t${dedicateProcessor.id}->n.t${networkProcessor.id}")
                // 요청 추적 로그에도 남긴다.
                // ChannelRequestLogger.logger.info(s"d.t ${dedicateProcessor.id}->n.t ${networkProcessor.id}, channel ID: ${selectedChannel.id()}")
              } else {
                // DT 쪽에 더 이상 채널이 없다면 zombie 상태로 본다.
                println(s"d.t->n.t zombie channel")
              }
            case None =>
              // 원래 NT가 더 이상 존재하지 않으면 selector 이동은 포기하고 메타 상태만 정리한다.
              println(s"d.t->n.t zombie channel (missing original nt: ${selectedChannel.ntID})")
          }

          // 채널 메타 상태도 "DT 위에 있지 않음"으로 되돌리고,
          selectedChannel.isOnDt = false
          managedStatsByChannel.get(selectedChannel).foreach { stats =>
            val boundaryFromOps = stats.dtOpsWindow.sum.toLong
            // NT residency용 윈도우와 관련 변수를 모두 초기화하고, 즉시 재-migration을 막는 barrier도 건다.
            resetStatsForNetwork(selectedChannel, stats, applyReturnBarrier = true)
            // DT -> NT 경계에서는 DT window 합과 reset 직후 NT 시작값을 남긴다.
            rememberBoundary(stats, boundaryType = 2, fromOps = boundaryFromOps, toOps = stats.ntOpsWindow.sum.toLong)
          }
          // DT는 다시 idle 상태가 되며,
          markDedicateProcessorIdle(dedicateProcessor)
          // 채널 -> DT 매핑도 제거한다.
          dedicateProcessorByChannel -= selectedChannel

        case None =>
          // 채널 매핑 자체가 없으면 역시 zombie로 보고 메타 상태만 정리한다.
          selectedChannel.isOnDt = false
          managedStatsByChannel.get(selectedChannel).foreach { stats =>
            val boundaryFromOps = stats.dtOpsWindow.sum.toLong
            resetStatsForNetwork(selectedChannel, stats, applyReturnBarrier = true)
            rememberBoundary(stats, boundaryType = 2, fromOps = boundaryFromOps, toOps = stats.ntOpsWindow.sum.toLong)
          }
          println(s"d.t->n.t zombie channel (no mapping)")
      }

      true
    }

    // 전달받은 채널을 마이그레이션한다.
    private def migrateDT(migrateCandidate: Option[KafkaChannel]): Boolean = {
      // 고를 수 있는 채널이 없으면 종료한다.
      if (migrateCandidate.isEmpty) return false

      val selectedChannel = migrateCandidate.get
      if (selectedChannel.target != 1 && (!hasIdleDedicateProcessor || dedicateProcessorByChannel.contains(selectedChannel))) {
        return false
      }

      // Processor 쪽에 "이 채널은 NT -> DT 이동 예정"이라고 미리 알린다.
      // 실제 응답 전송이 끝나면 Processor가 `muteFormove = 1`로 바꿔 준다.
      selectedChannel.target = 1

      // 채널이 원래 붙어 있던 NT를 찾는다.
      val networkProcessorOpt = findOriginalNetworkProcessor(selectedChannel)
      if (networkProcessorOpt.isEmpty) {
        selectedChannel.target = 0
        selectedChannel.muteFormove = 0
        println(s"n.t->d.t zombie channel (missing original nt: ${selectedChannel.ntID})")
        return false
      }
      val networkProcessor = networkProcessorOpt.get

      // 현재 이 채널이 정말 원래 NT selector에 아직 남아 있는지 확인한다.
      val channelStillOwnedByNetworkProcessor =
        selectorOwnsChannel(networkProcessor, selectedChannel)

      // NT -> DT migration은 응답 경계가 끝난 뒤 mute state가 정확히 MUTED일 때만 허용한다.
      // 그래야 DT selector에서 재등록 직후 unmute가 가능하고, OP_READ가 다시 열려 다음 receive를 받을 수 있다.
      // MUTED_AND_* 상태를 들고 DT로 넘기면 재등록은 되더라도 read가 다시 열리지 않아 DT 경로가 정체될 수 있다.
      val readyToMoveWithStableMuteState =
        selectedChannel.muteFormove == 1 &&
          selectedChannel.muteState() == ChannelMuteState.MUTED

      // 이동 가능 조건:
      // 1. Processor가 응답 전송 후 이동 허가 신호를 줬고, 채널이 안정적인 MUTED 상태인 경우
      // 2. NT selector 쪽에서 이미 채널이 사라진 경우
      // canMoveIdleChannel fallback은 NT -> DT에서는 사용하지 않는다.
      // idle 상태여도 MUTED가 아니면 DT에서 read가 다시 열리지 않을 수 있기 때문이다.
      val readyToMove =
        readyToMoveWithStableMuteState ||
          !channelStillOwnedByNetworkProcessor

      // 이번 tick에 아직 이동할 수 없으면 pending 상태만 유지하고 다음 tick에 다시 본다.
      if (!readyToMove) return false

      // 이동 예약 플래그를 초기화한다.
      selectedChannel.target = 0
      selectedChannel.muteFormove = 0
      val stats = managedStats(selectedChannel)
      val boundaryFromOps = stats.ntOpsWindow.sum.toLong
      // return 기준선으로 쓸 현재 NT 평균 처리량을 먼저 잡아 둔다.
      val capturedReturnThroughput = Math.max(1L, stats.ntOpsWindow.avgOpsN)

      // NT가 여전히 채널을 소유 중이면 정상 migration 경로로 진행한다.
      val migrationCompleted = if (channelStillOwnedByNetworkProcessor && hasIdleDedicateProcessor) {
        // idle DT 하나를 꺼내 이 채널 전용 owner로 배정한다.
        val dedicateProcessor = idleDedicateProcessors.head
        // 양쪽 owner의 produce 관측 집합에서 이 채널을 제거해 cycle 경계를 분리한다.
        networkProcessor.clearProducePollDetection(selectedChannel.id())
        dedicateProcessor.clearProducePollDetection(selectedChannel.id())
        val oldNetworkSelectionKey = selectedChannel.selectionKey()
        // 같은 KafkaChannel 객체를 DT selector에 먼저 재등록한다.
        dedicateProcessor.selector.reregister(selectedChannel)
        // DT 쪽에서도 targetChannel 추적 엔트리를 보장한다.
        dedicateProcessor.selector.registerChannelInfo(selectedChannel.id())
        // DT selector가 즉시 새 채널을 보게 깨운다.
        dedicateProcessor.selector.wakeup()
        // 기존 NT selector에서는 ownership을 제거한다.
        networkProcessor.selector.unRegisterChannelForMigration(selectedChannel.id(), oldNetworkSelectionKey)
        // manager 내부 매핑과 채널 상태를 DT residency로 바꾼다.
        dedicateProcessorByChannel += (selectedChannel -> dedicateProcessor)
        selectedChannel.isOnDt = true
        // DT용 윈도우와 return 기준선을 새로 세팅한다.
        resetStatsForDedicate(selectedChannel, stats, capturedReturnThroughput)
        // NT -> DT 경계에서는 NT window 합과 reset 직후 DT 시작값을 남긴다.
        rememberBoundary(stats, boundaryType = 1, fromOps = boundaryFromOps, toOps = stats.dtOpsWindow.sum.toLong)
        // println(s"n.t${networkProcessor.id}->d.t${dedicateProcessor.id}")
        // ChannelRequestLogger.logger.info(
          // s"n.t ${networkProcessor.id}->d.t ${dedicateProcessor.id}, channel ID: ${selectedChannel.id()}, threshold: ${capturedReturnThroughput}"
        // )
        // 배정된 DT는 idle 집합에서 제거한다.
        markDedicateProcessorBusy(dedicateProcessor)
        true
      } else {
        println(s"n.t->d.t zombie channel")
        false
      }

      migrationCompleted
    }

    private def padRight(value: String, width: Int): String = {
      if (value.length >= width) value
      else value + (" " * (width - value.length))
    }

    private def formatRealtimeProcessorRow(
      channel: KafkaChannel,
      ownerLabel: String,
      statsOpt: Option[ManagedChannelStats]
    ): String = {
      val firstSeenClientId = Option(channel.firstSeenClientId).getOrElse("unknown")
      // val rateLabel = s""
// val state =
          //   s"sumF=${stats.sumF} returnDetect=${stats.consecutiveReturnDetections} "
          //   // s"sumF=${stats.sumF} returnDetect=${stats.consecutiveReturnDetections} returnThroughput=${stats.returnThroughput} " +
            //   s"target=${channel.target} muteForMove=${channel.muteFormove} "
      statsOpt match {
        case Some(stats) =>
          val ntStats =
            s"ntAvgOps=${stats.ntOpsWindow.avgOpsN} " +
              s"ntOpsWindow=${formatRecentOpsWindow(stats.ntOpsWindow, displayedOpsWindowSize)}"
          val dtStats =
            s"dtAvgOps=${stats.dtOpsWindow.avgOpsN} " +
              s"dtOpsWindow=${formatRecentOpsWindow(stats.dtOpsWindow, displayedOpsWindowSize)}"
            
          s"${padRight(ownerLabel, 18)} " +
            s"${padRight(s"[${firstSeenClientId}]", 40)}" +
            s"${padRight(ntStats, 60)} " +
            s"${padRight(dtStats, 60)} "


        case None =>
          val missing = s"stats=missing target=${channel.target} muteForMove=${channel.muteFormove}"
          s"${padRight(ownerLabel, 18)} " +
            s"${padRight(s"[${firstSeenClientId}]", 40)} " +
            missing
      }
    }

    private def hasRecentActivity(window: OpsWindowStats, sampleSize: Int): Boolean = {
      val count = Math.min(window.filled, sampleSize)
      var checked = 0
      var sourceIndex = (window.index - count + window.values.length) % window.values.length
      while (checked < count) {
        if (window.values(sourceIndex) != 0) return true
        sourceIndex = (sourceIndex + 1) % window.values.length
        checked += 1
      }
      false
    }

    private def hasConsecutiveZeroOps(window: OpsWindowStats, sampleSize: Int): Boolean = {
      val count = Math.min(window.filled, sampleSize)
      if (count < sampleSize) return false

      var checked = 0
      var sourceIndex = (window.index - count + window.values.length) % window.values.length
      while (checked < count) {
        if (window.values(sourceIndex) != 0) return false
        sourceIndex = (sourceIndex + 1) % window.values.length
        checked += 1
      }
      true
    }

    private def shouldLogChannel(channel: KafkaChannel, statsOpt: Option[ManagedChannelStats], onDt: Boolean): Boolean = {
      statsOpt match {
        case Some(stats) =>
          val currentOpsWindow =
            if (onDt) stats.dtOpsWindow
            else stats.ntOpsWindow

          val hasStateSignal =
            stats.sumF > 0 ||
              stats.consecutiveReturnDetections > 0 ||
              stats.hasPendingBoundaryLog ||
              channel.target != 0 ||
              channel.muteFormove != 0

          val hasRecentOpsSignal = hasRecentActivity(currentOpsWindow, displayedOpsWindowSize)
          val hasDetectionRangeZeroStreak = hasConsecutiveZeroOps(currentOpsWindow, detectionWindowSize)

          hasStateSignal || (hasRecentOpsSignal && !hasDetectionRangeZeroStreak)
        case None =>
          channel.target != 0 || channel.muteFormove != 0
      }
    }

    private def windowOpsPerSecond(window: OpsWindowStats): Double = {
      if (window.filled == 0) 0.0
      // else window.sum.toDouble * 1000.0 / (window.filled.toDouble * tickIntervalMs.toDouble)
      else window.sum.toDouble
    }

    private def logRealtimeServiceThroughput(currentNetworkChannels: mutable.Map[KafkaChannel, Processor]): Unit = {
      // 서비스별 총 throughput과 함께, 출력 시점에 NT/DT 어디에 채널이 있는지도 같이 집계한다.
      val serviceThroughput =
        mutable.LinkedHashMap[String, (Int, Double, Int, Double, Int, Double, Int)]()
      // 최근 owner 전환 경계는 서비스 로그에 함께 붙인다.
      val serviceBoundaries = mutable.LinkedHashMap[String, mutable.ArrayBuffer[String]]()
      val loggedBoundaryChannels = mutable.ArrayBuffer[KafkaChannel]()

      currentNetworkChannels.foreach { case (channel, _) =>
        val statsOpt = managedStatsByChannel.get(channel)
        if (shouldLogChannel(channel, statsOpt, onDt = false)) {
          val serviceName = Option(channel.firstSeenClientId).getOrElse("unknown")
          val dataRate = channel.firstSeenDataRate
          val throughputPerSecond = statsOpt.map(stats => windowOpsPerSecond(stats.ntOpsWindow)).getOrElse(0.0)
          val (existingRate, existingThroughput, existingChannels, existingNtThroughput, existingNtChannels, existingDtThroughput, existingDtChannels) =
            serviceThroughput.getOrElse(serviceName, (dataRate, 0.0, 0, 0.0, 0, 0.0, 0))
          serviceThroughput.update(
            serviceName,
            (
              Math.max(existingRate, dataRate),
              existingThroughput + throughputPerSecond,
              existingChannels + 1,
              existingNtThroughput + throughputPerSecond,
              existingNtChannels + 1,
              existingDtThroughput,
              existingDtChannels
            )
          )
          statsOpt.foreach { stats =>
            if (stats.hasPendingBoundaryLog) {
              val boundaries = serviceBoundaries.getOrElseUpdate(serviceName, mutable.ArrayBuffer[String]())
              boundaries +=
                s"${formatBoundaryType(stats.lastBoundaryType)}(fromOps=${stats.lastBoundaryFromOps},toOps=${stats.lastBoundaryToOps})"
              loggedBoundaryChannels += channel
            }
          }
        }
      }

      dedicateProcessorByChannel.foreach { case (channel, _) =>
        val statsOpt = managedStatsByChannel.get(channel)
        if (shouldLogChannel(channel, statsOpt, onDt = true)) {
          val serviceName = Option(channel.firstSeenClientId).getOrElse("unknown")
          val dataRate = channel.firstSeenDataRate
          val throughputPerSecond = statsOpt.map(stats => windowOpsPerSecond(stats.dtOpsWindow)).getOrElse(0.0)
          val (existingRate, existingThroughput, existingChannels, existingNtThroughput, existingNtChannels, existingDtThroughput, existingDtChannels) =
            serviceThroughput.getOrElse(serviceName, (dataRate, 0.0, 0, 0.0, 0, 0.0, 0))
          serviceThroughput.update(
            serviceName,
            (
              Math.max(existingRate, dataRate),
              existingThroughput + throughputPerSecond,
              existingChannels + 1,
              existingNtThroughput,
              existingNtChannels,
              existingDtThroughput + throughputPerSecond,
              existingDtChannels + 1
            )
          )
          statsOpt.foreach { stats =>
            if (stats.hasPendingBoundaryLog) {
              val boundaries = serviceBoundaries.getOrElseUpdate(serviceName, mutable.ArrayBuffer[String]())
              boundaries +=
                s"${formatBoundaryType(stats.lastBoundaryType)}(fromOps=${stats.lastBoundaryFromOps},toOps=${stats.lastBoundaryToOps})"
              loggedBoundaryChannels += channel
            }
          }
        }
      }

      val lines = serviceThroughput.toSeq
        .sortBy { case (serviceName, (dataRate, _, _, _, _, _, _)) => (dataRate, serviceName) }
        .map { case (serviceName, (_, throughputPerSecond, channelCount, ntThroughputPerSecond, ntChannelCount, dtThroughputPerSecond, dtChannelCount)) =>
            val boundaryLabel =
              serviceBoundaries.get(serviceName).filter(_.nonEmpty) match {
                case Some(boundaries) => s" boundary=${boundaries.mkString("[", ", ", "]")}"
                case None => ""
              }
            s"${padRight(s"[${serviceName}]", 40)}" +
            s"${padRight(f"throughputPerSec=$throughputPerSecond%.2f", 32)} " +
            s"[NT] ops=${f"$ntThroughputPerSecond%.2f"} " +
            s"[DT] ops=${f"$dtThroughputPerSecond%.2f"}" +
            boundaryLabel
        }

      if (lines.nonEmpty) {
        ChannelRequestLogger.logger.info("\n" + lines.mkString("\n"))
        // 바운더리 정보는 한 번 출력했으면 지워서 같은 경계가 계속 반복 표기되지 않게 한다.
        loggedBoundaryChannels.foreach { channel =>
          managedStatsByChannel.get(channel).foreach(_.hasPendingBoundaryLog = false)
        }
      }
    }

    // 현재 tick 시점의 NT/DT 채널 상태를 하나의 목록으로 합쳐 로그로 남긴다.
    // 정렬은 저장된 dataRate와 firstSeenClientId를 기준으로 하며, 같은 값이면 NT를 먼저 보여준다.
    private def logRealtimeProcessorStates(currentNetworkChannels: mutable.Map[KafkaChannel, Processor]): Unit = {
      val dedicateChannels = dedicateProcessorByChannel.keySet.toSet

      val ntRows = currentNetworkChannels.toSeq
        .filterNot { case (channel, _) => dedicateChannels.contains(channel) }
        .flatMap { case (channel, networkProcessor) =>
          val statsOpt = managedStatsByChannel.get(channel)
          if (!shouldLogChannel(channel, statsOpt, onDt = false)) None
          else {
            val firstSeenClientId = Option(channel.firstSeenClientId).getOrElse("unknown")
            Some(
              (
                channel.firstSeenDataRate,
                firstSeenClientId,
                0,
                networkProcessor.id,
                formatRealtimeProcessorRow(
                  channel,
                  s"[NT] nt=${networkProcessor.id}",
                  statsOpt
                )
              )
            )
          }
        }

      val dtRows = dedicateProcessorByChannel.toSeq
        .flatMap { case (channel, dedicateProcessor) =>
          val statsOpt = managedStatsByChannel.get(channel)
          if (!shouldLogChannel(channel, statsOpt, onDt = true)) None
          else {
            val firstSeenClientId = Option(channel.firstSeenClientId).getOrElse("unknown")
            Some(
              (
                channel.firstSeenDataRate,
                firstSeenClientId,
                1,
                dedicateProcessor.id,
                formatRealtimeProcessorRow(
                  channel,
                  s"[DT] nt=${channel.ntID} dt=${dedicateProcessor.id}",
                  statsOpt
                )
              )
            )
          }
        }

      val lines = (ntRows ++ dtRows)
        .sortBy { case (dataRate, firstSeenClientId, roleOrder, ownerId, _) =>
          (dataRate, firstSeenClientId, roleOrder, ownerId)
        }
        .map { case (_, _, _, _, line) => line }

      if (lines.nonEmpty) {
        ChannelRequestLogger.logger.info("\n" + lines.mkString("\n"))
      }
    }

    private def sleepToNextTick(loopStartNs: Long): Unit = {
      // 루프 전체가 사용한 시간을 ms 단위로 계산한다.
      val elapsedMs = (nanoTime() - loopStartNs) / 1_000_000
      // 목표 주기에서 사용 시간을 뺀 값이 실제 sleep 시간이다.
      val sleepMs = tickIntervalMs - elapsedMs
      // 이미 목표 주기를 초과한 경우에는 sleep하지 않는다.
      if (sleepMs > 0) Thread.sleep(sleepMs)
    }
  }
}
