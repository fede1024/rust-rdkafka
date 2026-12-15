//! Admin client.
//!
//! The main object is the [`AdminClient`] struct.
//!
//! [`AdminClient`]: struct.AdminClient.html

use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use futures_channel::oneshot;
use futures_util::future::{self, Either, FutureExt};
use futures_util::ready;

use rdkafka_sys as rdsys;
use rdkafka_sys::types::*;

use crate::client::{Client, ClientContext, DefaultClientContext, NativeQueue};
use crate::config::{ClientConfig, FromClientConfig, FromClientConfigAndContext};
use crate::error::{IsError, KafkaError, KafkaResult, RDKafkaError};
use crate::log::{trace, warn};
use crate::util::{cstr_to_owned, AsCArray, ErrBuf, IntoOpaque, KafkaDrop, NativePtr, Timeout};
use crate::TopicPartitionList;

//
// ********** ADMIN CLIENT **********
//

/// A client for the Kafka admin API.
///
/// `AdminClient` provides programmatic access to managing a Kafka cluster,
/// notably manipulating topics, partitions, and configuration paramaters.
pub struct AdminClient<C: ClientContext> {
    client: Client<C>,
    queue: Arc<NativeQueue>,
    should_stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl<C: ClientContext> fmt::Debug for AdminClient<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("AdminClient");
        debug.field("has_handle", &self.handle.is_some());
        debug.field("stop_requested", &self.should_stop.load(Ordering::Relaxed));
        debug.finish()
    }
}

impl<C: ClientContext> AdminClient<C> {
    /// Creates new topics according to the provided `NewTopic` specifications.
    ///
    /// Note that while the API supports creating multiple topics at once, it
    /// is not transactional. Creation of some topics may succeed while others
    /// fail. Be sure to check the result of each individual operation.
    pub fn create_topics<'a, I>(
        &self,
        topics: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<TopicResult>>>
    where
        I: IntoIterator<Item = &'a NewTopic<'a>>,
    {
        match self.create_topics_inner(topics, opts) {
            Ok(rx) => Either::Left(CreateTopicsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn create_topics_inner<'a, I>(
        &self,
        topics: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a NewTopic<'a>>,
    {
        let mut native_topics = Vec::new();
        let mut err_buf = ErrBuf::new();
        for t in topics {
            native_topics.push(t.to_native(&mut err_buf)?);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_CreateTopics(
                self.client.native_ptr(),
                native_topics.as_c_array(),
                native_topics.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Deletes the named topics.
    ///
    /// Note that while the API supports deleting multiple topics at once, it is
    /// not transactional. Deletion of some topics may succeed while others
    /// fail. Be sure to check the result of each individual operation.
    pub fn delete_topics(
        &self,
        topic_names: &[&str],
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<TopicResult>>> {
        match self.delete_topics_inner(topic_names, opts) {
            Ok(rx) => Either::Left(DeleteTopicsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn delete_topics_inner(
        &self,
        topic_names: &[&str],
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let mut native_topics = Vec::new();
        let mut err_buf = ErrBuf::new();
        for tn in topic_names {
            let tn_c = CString::new(*tn)?;
            let native_topic = unsafe {
                NativeDeleteTopic::from_ptr(rdsys::rd_kafka_DeleteTopic_new(tn_c.as_ptr())).unwrap()
            };
            native_topics.push(native_topic);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_DeleteTopics(
                self.client.native_ptr(),
                native_topics.as_c_array(),
                native_topics.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Deletes the named groups.
    pub fn delete_groups(
        &self,
        group_names: &[&str],
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<GroupResult>>> {
        match self.delete_groups_inner(group_names, opts) {
            Ok(rx) => Either::Left(DeleteGroupsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn delete_groups_inner(
        &self,
        group_names: &[&str],
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let mut native_groups = Vec::new();
        let mut err_buf = ErrBuf::new();
        for gn in group_names {
            let gn_t = CString::new(*gn)?;
            let native_group = unsafe {
                NativeDeleteGroup::from_ptr(rdsys::rd_kafka_DeleteGroup_new(gn_t.as_ptr())).unwrap()
            };
            native_groups.push(native_group);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;

        unsafe {
            rdsys::rd_kafka_DeleteGroups(
                self.client.native_ptr(),
                native_groups.as_c_array(),
                native_groups.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            )
        }
        Ok(rx)
    }

    /// Adds additional partitions to existing topics according to the provided
    /// `NewPartitions` specifications.
    ///
    /// Note that while the API supports creating partitions for multiple topics
    /// at once, it is not transactional. Creation of partitions for some topics
    /// may succeed while others fail. Be sure to check the result of each
    /// individual operation.
    pub fn create_partitions<'a, I>(
        &self,
        partitions: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<TopicResult>>>
    where
        I: IntoIterator<Item = &'a NewPartitions<'a>>,
    {
        match self.create_partitions_inner(partitions, opts) {
            Ok(rx) => Either::Left(CreatePartitionsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn create_partitions_inner<'a, I>(
        &self,
        partitions: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a NewPartitions<'a>>,
    {
        let mut native_partitions = Vec::new();
        let mut err_buf = ErrBuf::new();
        for p in partitions {
            native_partitions.push(p.to_native(&mut err_buf)?);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_CreatePartitions(
                self.client.native_ptr(),
                native_partitions.as_c_array(),
                native_partitions.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Deletes records from a topic.
    ///
    /// The provided `offsets` is a topic partition list specifying which
    /// records to delete from a list of topic partitions. For each entry in the
    /// list, the messages at offsets before the specified offsets (exclusive)
    /// in the specified partition will be deleted. Use offset [`crate::Offset::End`]
    /// to delete all records in the partition.
    ///
    /// Returns a topic partition list describing the result of the deletion. If
    /// the operation succeeded for a partition, the offset for that partition
    /// will be set to the post-deletion low-water mark for that partition. If
    /// the operation failed for a partition, there will be an error for that
    /// partition's entry in the list.
    pub fn delete_records(
        &self,
        offsets: &TopicPartitionList,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<TopicPartitionList>> {
        match self.delete_records_inner(offsets, opts) {
            Ok(rx) => Either::Left(DeleteRecordsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn delete_records_inner(
        &self,
        offsets: &TopicPartitionList,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let mut err_buf = ErrBuf::new();
        let delete_records = unsafe {
            NativeDeleteRecords::from_ptr(rdsys::rd_kafka_DeleteRecords_new(offsets.ptr()))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation(err_buf.to_string()))?;
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_DeleteRecords(
                self.client.native_ptr(),
                &mut delete_records.ptr(),
                1,
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Retrieves the configuration parameters for the specified resources.
    ///
    /// Note that while the API supports describing multiple configurations at
    /// once, it is not transactional. There is no guarantee that you will see
    /// a consistent snapshot of the configuration across different resources.
    pub fn describe_configs<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<ConfigResourceResult>>>
    where
        I: IntoIterator<Item = &'a ResourceSpecifier<'a>>,
    {
        match self.describe_configs_inner(configs, opts) {
            Ok(rx) => Either::Left(DescribeConfigsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn describe_configs_inner<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a ResourceSpecifier<'a>>,
    {
        let mut native_configs = Vec::new();
        let mut err_buf = ErrBuf::new();
        for c in configs {
            let (name, typ) = match c {
                ResourceSpecifier::Topic(name) => (
                    CString::new(*name)?,
                    RDKafkaResourceType::RD_KAFKA_RESOURCE_TOPIC,
                ),
                ResourceSpecifier::Group(name) => (
                    CString::new(*name)?,
                    RDKafkaResourceType::RD_KAFKA_RESOURCE_GROUP,
                ),
                ResourceSpecifier::Broker(id) => (
                    CString::new(format!("{}", id))?,
                    RDKafkaResourceType::RD_KAFKA_RESOURCE_BROKER,
                ),
            };
            native_configs.push(unsafe {
                NativeConfigResource::from_ptr(rdsys::rd_kafka_ConfigResource_new(
                    typ,
                    name.as_ptr(),
                ))
                .unwrap()
            });
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_DescribeConfigs(
                self.client.native_ptr(),
                native_configs.as_c_array(),
                native_configs.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Sets configuration parameters for the specified resources,
    /// resetting unspecified parameters to their default values.
    ///
    /// Note that while the API supports altering multiple resources at once, it
    /// is not transactional. Alteration of some resources may succeed while
    /// others fail. Be sure to check the result of each individual operation.
    pub fn alter_configs<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<AlterConfigsResult>>>
    where
        I: IntoIterator<Item = &'a AlterConfig<'a>>,
    {
        match self.alter_configs_inner(configs, opts) {
            Ok(rx) => Either::Left(AlterConfigsFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn alter_configs_inner<'a, I>(
        &self,
        configs: I,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>>
    where
        I: IntoIterator<Item = &'a AlterConfig<'a>>,
    {
        let mut native_configs = Vec::new();
        let mut err_buf = ErrBuf::new();
        for c in configs {
            native_configs.push(c.to_native(&mut err_buf)?);
        }
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_AlterConfigs(
                self.client.native_ptr(),
                native_configs.as_c_array(),
                native_configs.len(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Describes the named topics, including their topic IDs and partitions.
    ///
    /// The result contains one entry per topic, in the order the topics were
    /// requested. A topic that does not exist, or that the client is not
    /// authorized to describe, is reported as an `Err` holding the topic name
    /// and the error code returned by the broker; this does not affect the
    /// other topics.
    ///
    /// The whole request fails with
    /// `KafkaError::AdminOp(RDKafkaErrorCode::InvalidArgument)` if
    /// `topic_names` contains an empty or duplicate name.
    ///
    /// An incomplete broker response is reported as
    /// `KafkaError::AdminOp(RDKafkaErrorCode::BadMessage)`.
    ///
    /// Topic IDs require Kafka 2.8 or later. See
    /// [`TopicDescription::topic_id`].
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example(
    /// #     admin: &rdkafka::admin::AdminClient<rdkafka::client::DefaultClientContext>,
    /// # ) -> rdkafka::error::KafkaResult<()> {
    /// use rdkafka::admin::AdminOptions;
    ///
    /// for result in admin
    ///     .describe_topics(&["orders"], &AdminOptions::new())
    ///     .await?
    /// {
    ///     match result {
    ///         Ok(topic) => println!("{}: {:?}", topic.name(), topic.topic_id()),
    ///         Err((name, code)) => eprintln!("could not describe {}: {}", name, code),
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn describe_topics(
        &self,
        topic_names: &[&str],
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<Vec<TopicDescriptionResult>>> {
        match self.describe_topics_inner(topic_names, opts) {
            Ok(rx) => Either::Left(DescribeTopicsFuture {
                rx,
                topic_count: topic_names.len(),
            }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn describe_topics_inner(
        &self,
        topic_names: &[&str],
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let topic_names = topic_names
            .iter()
            .map(|tn| CString::new(*tn))
            .collect::<Result<Vec<_>, _>>()?;
        let mut topic_name_ptrs = topic_names
            .iter()
            .map(|tn| tn.as_ptr())
            .collect::<Vec<*const c_char>>();
        // The collection holds copies of the names, so `topic_names` only has
        // to live until this call returns.
        let native_topics = unsafe {
            NativeTopicCollection::from_ptr(rdsys::rd_kafka_TopicCollection_of_topic_names(
                topic_name_ptrs.as_mut_ptr(),
                topic_name_ptrs.len(),
            ))
            .unwrap()
        };
        let mut err_buf = ErrBuf::new();
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_DescribeTopics(
                self.client.native_ptr(),
                native_topics.ptr(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Describes the cluster: its ID, its controller, and its brokers.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example(
    /// #     admin: &rdkafka::admin::AdminClient<rdkafka::client::DefaultClientContext>,
    /// # ) -> rdkafka::error::KafkaResult<()> {
    /// use rdkafka::admin::AdminOptions;
    ///
    /// let cluster = admin.describe_cluster(&AdminOptions::new()).await?;
    /// for node in cluster.nodes() {
    ///     println!("broker {} at {:?}:{:?}", node.id(), node.host(), node.port());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn describe_cluster(
        &self,
        opts: &AdminOptions,
    ) -> impl Future<Output = KafkaResult<ClusterDescription>> {
        match self.describe_cluster_inner(opts) {
            Ok(rx) => Either::Left(DescribeClusterFuture { rx }),
            Err(err) => Either::Right(future::err(err)),
        }
    }

    fn describe_cluster_inner(
        &self,
        opts: &AdminOptions,
    ) -> KafkaResult<oneshot::Receiver<NativeEvent>> {
        let mut err_buf = ErrBuf::new();
        let (native_opts, rx) = opts.to_native(self.client.native_ptr(), &mut err_buf)?;
        unsafe {
            rdsys::rd_kafka_DescribeCluster(
                self.client.native_ptr(),
                native_opts.ptr(),
                self.queue.ptr(),
            );
        }
        Ok(rx)
    }

    /// Returns the client underlying this admin client.
    pub fn inner(&self) -> &Client<C> {
        &self.client
    }
}

impl FromClientConfig for AdminClient<DefaultClientContext> {
    fn from_config(config: &ClientConfig) -> KafkaResult<AdminClient<DefaultClientContext>> {
        AdminClient::from_config_and_context(config, DefaultClientContext)
    }
}

impl<C: ClientContext> FromClientConfigAndContext<C> for AdminClient<C> {
    fn from_config_and_context(config: &ClientConfig, context: C) -> KafkaResult<AdminClient<C>> {
        let native_config = config.create_native_config()?;
        // librdkafka only provides consumer and producer types. We follow the
        // example of the Python bindings in choosing to pretend to be a
        // producer, as producer clients are allegedly more lightweight. [0]
        //
        // [0]: https://github.com/confluentinc/confluent-kafka-python/blob/bfb07dfbca47c256c840aaace83d3fe26c587360/confluent_kafka/src/Admin.c#L1492-L1493
        let client = Client::new(
            config,
            native_config,
            RDKafkaType::RD_KAFKA_PRODUCER,
            context,
        )?;
        let queue = Arc::new(client.new_native_queue());
        let should_stop = Arc::new(AtomicBool::new(false));
        let handle = start_poll_thread(queue.clone(), should_stop.clone());
        Ok(AdminClient {
            client,
            queue,
            should_stop,
            handle: Some(handle),
        })
    }
}

impl<C: ClientContext> Drop for AdminClient<C> {
    fn drop(&mut self) {
        trace!("Stopping polling");
        self.should_stop.store(true, Ordering::Relaxed);
        trace!("Waiting for polling thread termination");
        match self.handle.take().unwrap().join() {
            Ok(()) => trace!("Polling stopped"),
            Err(e) => warn!("Failure while terminating thread: {:?}", e),
        };
    }
}

fn start_poll_thread(queue: Arc<NativeQueue>, should_stop: Arc<AtomicBool>) -> JoinHandle<()> {
    thread::Builder::new()
        .name("admin client polling thread".into())
        .spawn(move || {
            trace!("Admin polling thread loop started");
            loop {
                let event = queue.poll(Duration::from_millis(100));
                if event.is_null() {
                    if should_stop.load(Ordering::Relaxed) {
                        // We received nothing and the thread should stop, so
                        // break the loop.
                        break;
                    }
                    continue;
                }
                let event = unsafe { NativeEvent::from_ptr(event).unwrap() };
                let tx: Box<oneshot::Sender<NativeEvent>> =
                    unsafe { IntoOpaque::from_ptr(rdsys::rd_kafka_event_opaque(event.ptr())) };
                let _ = tx.send(event);
            }
            trace!("Admin polling thread loop terminated");
        })
        .expect("Failed to start polling thread")
}

pub(crate) type NativeEvent = NativePtr<RDKafkaEvent>;

unsafe impl KafkaDrop for RDKafkaEvent {
    const TYPE: &'static str = "event";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_event_destroy;
}

unsafe impl Send for NativeEvent {}
unsafe impl Sync for NativeEvent {}

impl NativePtr<RDKafkaEvent> {
    fn check_error(&self) -> KafkaResult<()> {
        let err = unsafe { rdsys::rd_kafka_event_error(self.ptr()) };
        if err.is_error() {
            Err(KafkaError::AdminOp(err.into()))
        } else {
            Ok(())
        }
    }
}

//
// ********** ADMIN OPTIONS **********
//

/// Options for an admin API request.
#[derive(Default)]
pub struct AdminOptions {
    request_timeout: Option<Timeout>,
    operation_timeout: Option<Timeout>,
    validate_only: bool,
    broker_id: Option<i32>,
    include_authorized_operations: bool,
}

impl AdminOptions {
    /// Creates a new `AdminOptions`.
    pub fn new() -> AdminOptions {
        AdminOptions::default()
    }

    /// Sets the overall request timeout, including broker lookup, request
    /// transmission, operation time on broker, and response.
    ///
    /// Defaults to the `socket.timeout.ms` configuration parameter.
    pub fn request_timeout<T: Into<Timeout>>(mut self, timeout: Option<T>) -> Self {
        self.request_timeout = timeout.map(Into::into);
        self
    }

    /// Sets the broker's operation timeout, such as the timeout for
    /// CreateTopics to complete the creation of topics on the controller before
    /// returning a result to the application.
    ///
    /// If unset (the default), the API calls will return immediately after
    /// triggering the operation.
    ///
    /// Only the CreateTopics, DeleteTopics, and CreatePartitions API calls
    /// respect this option.
    pub fn operation_timeout<T: Into<Timeout>>(mut self, timeout: Option<T>) -> Self {
        self.operation_timeout = timeout.map(Into::into);
        self
    }

    /// Tells the broker to only validate the request, without performing the
    /// requested operation.
    ///
    /// Defaults to false.
    pub fn validate_only(mut self, validate_only: bool) -> Self {
        self.validate_only = validate_only;
        self
    }

    /// Override what broker the admin request will be sent to.
    ///
    /// By default, a reasonable broker will be selected automatically. See the
    /// librdkafka docs on `rd_kafka_AdminOptions_set_broker` for details.
    pub fn broker_id<T: Into<Option<i32>>>(mut self, broker_id: T) -> Self {
        self.broker_id = broker_id.into();
        self
    }

    /// Asks the broker to report the operations that the client is
    /// authorized to perform on the described resources.
    ///
    /// Defaults to false.
    ///
    /// Only the DescribeTopics and DescribeCluster API calls respect this
    /// option. See [`TopicDescription::authorized_operations`] and
    /// [`ClusterDescription::authorized_operations`].
    pub fn include_authorized_operations(mut self, include_authorized_operations: bool) -> Self {
        self.include_authorized_operations = include_authorized_operations;
        self
    }

    fn to_native(
        &self,
        client: *mut RDKafka,
        err_buf: &mut ErrBuf,
    ) -> KafkaResult<(NativeAdminOptions, oneshot::Receiver<NativeEvent>)> {
        let native_opts = unsafe {
            NativeAdminOptions::from_ptr(rdsys::rd_kafka_AdminOptions_new(
                client,
                RDKafkaAdminOp::RD_KAFKA_ADMIN_OP_ANY,
            ))
            .unwrap()
        };

        if let Some(timeout) = self.request_timeout {
            let res = unsafe {
                rdsys::rd_kafka_AdminOptions_set_request_timeout(
                    native_opts.ptr(),
                    timeout.as_millis(),
                    err_buf.as_mut_ptr(),
                    err_buf.capacity(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }

        if let Some(timeout) = self.operation_timeout {
            let res = unsafe {
                rdsys::rd_kafka_AdminOptions_set_operation_timeout(
                    native_opts.ptr(),
                    timeout.as_millis(),
                    err_buf.as_mut_ptr(),
                    err_buf.capacity(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }

        if self.validate_only {
            let res = unsafe {
                rdsys::rd_kafka_AdminOptions_set_validate_only(
                    native_opts.ptr(),
                    1, // true
                    err_buf.as_mut_ptr(),
                    err_buf.capacity(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }

        if let Some(broker_id) = self.broker_id {
            let res = unsafe {
                rdsys::rd_kafka_AdminOptions_set_broker(
                    native_opts.ptr(),
                    broker_id,
                    err_buf.as_mut_ptr(),
                    err_buf.capacity(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }

        if self.include_authorized_operations {
            // Unlike the setters above, this one returns an error object that
            // the caller owns, which `RDKafkaError` frees when dropped.
            let err = unsafe {
                RDKafkaError::from_ptr(
                    rdsys::rd_kafka_AdminOptions_set_include_authorized_operations(
                        native_opts.ptr(),
                        1, // true
                    ),
                )
            };
            if err.is_error() {
                return Err(KafkaError::AdminOpCreation(err.string()));
            }
        }

        let (tx, rx) = oneshot::channel();
        let tx = Box::into_raw(Box::new(tx)) as *mut c_void;
        unsafe { rdsys::rd_kafka_AdminOptions_set_opaque(native_opts.ptr(), tx) };

        Ok((native_opts, rx))
    }
}

unsafe impl KafkaDrop for RDKafkaAdminOptions {
    const TYPE: &'static str = "admin options";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_AdminOptions_destroy;
}

type NativeAdminOptions = NativePtr<RDKafkaAdminOptions>;

fn check_rdkafka_invalid_arg(res: RDKafkaRespErr, err_buf: &ErrBuf) -> KafkaResult<()> {
    match res.into() {
        RDKafkaErrorCode::NoError => Ok(()),
        RDKafkaErrorCode::InvalidArgument => {
            let msg = if err_buf.len() == 0 {
                "invalid argument".into()
            } else {
                err_buf.to_string()
            };
            Err(KafkaError::AdminOpCreation(msg))
        }
        res => Err(KafkaError::AdminOpCreation(format!(
            "setting admin options returned unexpected error code {}",
            res
        ))),
    }
}

//
// ********** RESPONSE HANDLING **********
//

/// The result of an individual CreateTopic, DeleteTopic, or
/// CreatePartition operation.
pub type TopicResult = Result<String, (String, RDKafkaErrorCode)>;

fn build_topic_results(topics: *const *const RDKafkaTopicResult, n: usize) -> Vec<TopicResult> {
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let topic = unsafe { *topics.add(i) };
        let name = unsafe { cstr_to_owned(rdsys::rd_kafka_topic_result_name(topic)) };
        let err = unsafe { rdsys::rd_kafka_topic_result_error(topic) };
        if err.is_error() {
            out.push(Err((name, err.into())));
        } else {
            out.push(Ok(name));
        }
    }
    out
}

/// The result of a DeleteGroup operation.
pub type GroupResult = Result<String, (String, RDKafkaErrorCode)>;

fn build_group_results(groups: *const *const RDKafkaGroupResult, n: usize) -> Vec<GroupResult> {
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let group = unsafe { *groups.add(i) };
        let name = unsafe { cstr_to_owned(rdsys::rd_kafka_group_result_name(group)) };
        let err = unsafe {
            let err = rdsys::rd_kafka_group_result_error(group);
            rdsys::rd_kafka_error_code(err)
        };
        if err.is_error() {
            out.push(Err((name, err.into())));
        } else {
            out.push(Ok(name));
        }
    }
    out
}

//
// Create topic handling
//

/// Configuration for a CreateTopic operation.
#[derive(Debug)]
pub struct NewTopic<'a> {
    /// The name of the new topic.
    pub name: &'a str,
    /// The initial number of partitions.
    pub num_partitions: i32,
    /// The initial replication configuration.
    pub replication: TopicReplication<'a>,
    /// The initial configuration parameters for the topic.
    pub config: Vec<(&'a str, &'a str)>,
}

impl<'a> NewTopic<'a> {
    /// Creates a new `NewTopic`.
    pub fn new(
        name: &'a str,
        num_partitions: i32,
        replication: TopicReplication<'a>,
    ) -> NewTopic<'a> {
        NewTopic {
            name,
            num_partitions,
            replication,
            config: Vec::new(),
        }
    }

    /// Sets a new parameter in the initial topic configuration.
    pub fn set(mut self, key: &'a str, value: &'a str) -> NewTopic<'a> {
        self.config.push((key, value));
        self
    }

    fn to_native(&self, err_buf: &mut ErrBuf) -> KafkaResult<NativeNewTopic> {
        let name = CString::new(self.name)?;
        let repl = match self.replication {
            TopicReplication::Fixed(n) => n,
            TopicReplication::Variable(partitions) => {
                if partitions.len() as i32 != self.num_partitions {
                    return Err(KafkaError::AdminOpCreation(format!(
                        "replication configuration for topic '{}' assigns {} partition(s), \
                         which does not match the specified number of partitions ({})",
                        self.name,
                        partitions.len(),
                        self.num_partitions,
                    )));
                }
                -1
            }
        };
        // N.B.: we wrap topic immediately, so that it is destroyed via the
        // NativeNewTopic's Drop implementation if replica assignment or config
        // installation fails.
        let topic = unsafe {
            NativeNewTopic::from_ptr(rdsys::rd_kafka_NewTopic_new(
                name.as_ptr(),
                self.num_partitions,
                repl,
                err_buf.as_mut_ptr(),
                err_buf.capacity(),
            ))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation(err_buf.to_string()))?;

        if let TopicReplication::Variable(assignment) = self.replication {
            for (partition_id, broker_ids) in assignment.iter().enumerate() {
                let res = unsafe {
                    rdsys::rd_kafka_NewTopic_set_replica_assignment(
                        topic.ptr(),
                        partition_id as i32,
                        broker_ids.as_ptr() as *mut i32,
                        broker_ids.len(),
                        err_buf.as_mut_ptr(),
                        err_buf.capacity(),
                    )
                };
                check_rdkafka_invalid_arg(res, err_buf)?;
            }
        }
        for (key, val) in &self.config {
            let key_c = CString::new(*key)?;
            let val_c = CString::new(*val)?;
            let res = unsafe {
                rdsys::rd_kafka_NewTopic_set_config(topic.ptr(), key_c.as_ptr(), val_c.as_ptr())
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }
        Ok(topic)
    }
}

/// An assignment of partitions to replicas.
///
/// Each element in the outer slice corresponds to the partition with that
/// index. The inner slice specifies the broker IDs to which replicas of that
/// partition should be assigned.
pub type PartitionAssignment<'a> = &'a [&'a [i32]];

/// Replication configuration for a new topic.
#[derive(Debug)]
pub enum TopicReplication<'a> {
    /// All partitions should use the same fixed replication factor.
    Fixed(i32),
    /// Each partition should use the replica assignment from
    /// `PartitionAssignment`.
    Variable(PartitionAssignment<'a>),
}

type NativeNewTopic = NativePtr<RDKafkaNewTopic>;

unsafe impl KafkaDrop for RDKafkaNewTopic {
    const TYPE: &'static str = "new topic";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_NewTopic_destroy;
}

struct CreateTopicsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for CreateTopicsFuture {
    type Output = KafkaResult<Vec<TopicResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_CreateTopics_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "create topics request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let topics = unsafe { rdsys::rd_kafka_CreateTopics_result_topics(res, &mut n) };
        Poll::Ready(Ok(build_topic_results(topics, n)))
    }
}

//
// Delete topic handling
//

type NativeDeleteTopic = NativePtr<RDKafkaDeleteTopic>;

unsafe impl KafkaDrop for RDKafkaDeleteTopic {
    const TYPE: &'static str = "delete topic";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_DeleteTopic_destroy;
}

struct DeleteTopicsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DeleteTopicsFuture {
    type Output = KafkaResult<Vec<TopicResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DeleteTopics_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "delete topics request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let topics = unsafe { rdsys::rd_kafka_DeleteTopics_result_topics(res, &mut n) };
        Poll::Ready(Ok(build_topic_results(topics, n)))
    }
}

//
// Delete group handling
//

type NativeDeleteGroup = NativePtr<RDKafkaDeleteGroup>;

unsafe impl KafkaDrop for RDKafkaDeleteGroup {
    const TYPE: &'static str = "delete group";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_DeleteGroup_destroy;
}

struct DeleteGroupsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DeleteGroupsFuture {
    type Output = KafkaResult<Vec<GroupResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DeleteGroups_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "delete groups request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let groups = unsafe { rdsys::rd_kafka_DeleteGroups_result_groups(res, &mut n) };
        Poll::Ready(Ok(build_group_results(groups, n)))
    }
}

//
// Create partitions handling
//

/// Configuration for a CreatePartitions operation.
pub struct NewPartitions<'a> {
    /// The name of the topic to which partitions should be added.
    pub topic_name: &'a str,
    /// The total number of partitions after the operation completes.
    pub new_partition_count: usize,
    /// The replica assignments for the new partitions.
    pub assignment: Option<PartitionAssignment<'a>>,
}

impl<'a> NewPartitions<'a> {
    /// Creates a new `NewPartitions`.
    pub fn new(topic_name: &'a str, new_partition_count: usize) -> NewPartitions<'a> {
        NewPartitions {
            topic_name,
            new_partition_count,
            assignment: None,
        }
    }

    /// Sets the partition replica assignment for the new partitions. Only
    /// assignments for newly created replicas should be included.
    pub fn assign(mut self, assignment: PartitionAssignment<'a>) -> NewPartitions<'a> {
        self.assignment = Some(assignment);
        self
    }

    fn to_native(&self, err_buf: &mut ErrBuf) -> KafkaResult<NativeNewPartitions> {
        let name = CString::new(self.topic_name)?;
        if let Some(assignment) = self.assignment {
            // If assignment contains more than self.new_partition_count
            // entries, we'll trip an assertion in librdkafka that crashes the
            // process. Note that this check isn't a guarantee that the
            // partition assignment is valid, since the assignment should only
            // contain entries for the *new* partitions added, and not any
            // existing partitions, but we can let the server handle that
            // validation--we just need to make sure not to crash librdkafka.
            if assignment.len() > self.new_partition_count {
                return Err(KafkaError::AdminOpCreation(format!(
                    "partition assignment for topic '{}' assigns {} partition(s), \
                     which is more than the requested total number of partitions ({})",
                    self.topic_name,
                    assignment.len(),
                    self.new_partition_count,
                )));
            }
        }
        // N.B.: we wrap partition immediately, so that it is destroyed via
        // NativeNewPartitions's Drop implementation if replica assignment or
        // config installation fails.
        let partitions = unsafe {
            NativeNewPartitions::from_ptr(rdsys::rd_kafka_NewPartitions_new(
                name.as_ptr(),
                self.new_partition_count,
                err_buf.as_mut_ptr(),
                err_buf.capacity(),
            ))
        }
        .ok_or_else(|| KafkaError::AdminOpCreation(err_buf.to_string()))?;

        if let Some(assignment) = self.assignment {
            for (partition_id, broker_ids) in assignment.iter().enumerate() {
                let res = unsafe {
                    rdsys::rd_kafka_NewPartitions_set_replica_assignment(
                        partitions.ptr(),
                        partition_id as i32,
                        broker_ids.as_ptr() as *mut i32,
                        broker_ids.len(),
                        err_buf.as_mut_ptr(),
                        err_buf.capacity(),
                    )
                };
                check_rdkafka_invalid_arg(res, err_buf)?;
            }
        }
        Ok(partitions)
    }
}

type NativeNewPartitions = NativePtr<RDKafkaNewPartitions>;

unsafe impl KafkaDrop for RDKafkaNewPartitions {
    const TYPE: &'static str = "new partitions";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_NewPartitions_destroy;
}

struct CreatePartitionsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for CreatePartitionsFuture {
    type Output = KafkaResult<Vec<TopicResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_CreatePartitions_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "create partitions request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let topics = unsafe { rdsys::rd_kafka_CreatePartitions_result_topics(res, &mut n) };
        Poll::Ready(Ok(build_topic_results(topics, n)))
    }
}

//
// Delete records handling
//

type NativeDeleteRecords = NativePtr<RDKafkaDeleteRecords>;

unsafe impl KafkaDrop for RDKafkaDeleteRecords {
    const TYPE: &'static str = "delete records";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_DeleteRecords_destroy;
}

struct DeleteRecordsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DeleteRecordsFuture {
    type Output = KafkaResult<TopicPartitionList>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DeleteRecords_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "delete records request received response of incorrect type ({})",
                typ
            ))));
        }
        let tpl = unsafe {
            let tpl = rdsys::rd_kafka_DeleteRecords_result_offsets(res);
            TopicPartitionList::from_ptr(rdsys::rd_kafka_topic_partition_list_copy(tpl))
        };
        Poll::Ready(Ok(tpl))
    }
}

//
// Describe configs handling
//

/// The result of an individual DescribeConfig operation.
pub type ConfigResourceResult = Result<ConfigResource, RDKafkaErrorCode>;

/// Specification of a configurable resource.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ResourceSpecifier<'a> {
    /// A topic resource, identified by its name.
    Topic(&'a str),
    /// A group resource, identified by its ID.
    Group(&'a str),
    /// A broker resource, identified by its ID.
    Broker(i32),
}

/// A `ResourceSpecifier` that owns its data.
#[derive(Debug, Eq, PartialEq)]
pub enum OwnedResourceSpecifier {
    /// A topic resource, identified by its name.
    Topic(String),
    /// A group resource, identified by its ID.
    Group(String),
    /// A broker resource, identified by its ID.
    Broker(i32),
}

/// The source of a configuration entry.
#[derive(Debug, Eq, PartialEq)]
pub enum ConfigSource {
    /// Unknown. Note that Kafka brokers before v1.1.0 do not reliably provide
    /// configuration source information.
    Unknown,
    /// A dynamic topic configuration.
    DynamicTopic,
    /// A dynamic broker configuration.
    DynamicBroker,
    /// The default dynamic broker configuration.
    DynamicDefaultBroker,
    /// The static broker configuration.
    StaticBroker,
    /// The hardcoded default configuration.
    Default,
    /// A dynamic group configuration.
    DynamicGroup,
}

/// An individual configuration parameter for a `ConfigResource`.
#[derive(Debug, Eq, PartialEq)]
pub struct ConfigEntry {
    /// The name of the configuration parameter.
    pub name: String,
    /// The value of the configuration parameter.
    pub value: Option<String>,
    /// The source of the configuration parameter.
    pub source: ConfigSource,
    /// Whether the configuration parameter is read only.
    pub is_read_only: bool,
    /// Whether the configuration parameter currently has the default value.
    pub is_default: bool,
    /// Whether the configuration parameter contains sensitive data.
    pub is_sensitive: bool,
}

/// A configurable resource and its current configuration values.
#[derive(Debug)]
pub struct ConfigResource {
    /// Identifies the resource.
    pub specifier: OwnedResourceSpecifier,
    /// The current configuration parameters.
    pub entries: Vec<ConfigEntry>,
}

impl ConfigResource {
    /// Builds a `HashMap` of configuration entries, keyed by configuration
    /// entry name.
    pub fn entry_map(&self) -> HashMap<&str, &ConfigEntry> {
        self.entries.iter().map(|e| (&*e.name, e)).collect()
    }

    /// Searches the configuration entries to find the named parameter.
    ///
    /// For more efficient lookups, use `entry_map` to build a `HashMap`
    /// instead.
    pub fn get(&self, name: &str) -> Option<&ConfigEntry> {
        self.entries.iter().find(|e| e.name == name)
    }
}

type NativeConfigResource = NativePtr<RDKafkaConfigResource>;

unsafe impl KafkaDrop for RDKafkaConfigResource {
    const TYPE: &'static str = "config resource";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_ConfigResource_destroy;
}

fn extract_config_specifier(
    resource: *const RDKafkaConfigResource,
) -> KafkaResult<OwnedResourceSpecifier> {
    let typ = unsafe { rdsys::rd_kafka_ConfigResource_type(resource) };
    match typ {
        RDKafkaResourceType::RD_KAFKA_RESOURCE_TOPIC => {
            let name = unsafe { cstr_to_owned(rdsys::rd_kafka_ConfigResource_name(resource)) };
            Ok(OwnedResourceSpecifier::Topic(name))
        }
        RDKafkaResourceType::RD_KAFKA_RESOURCE_GROUP => {
            let name = unsafe { cstr_to_owned(rdsys::rd_kafka_ConfigResource_name(resource)) };
            Ok(OwnedResourceSpecifier::Group(name))
        }
        RDKafkaResourceType::RD_KAFKA_RESOURCE_BROKER => {
            let name = unsafe { CStr::from_ptr(rdsys::rd_kafka_ConfigResource_name(resource)) }
                .to_string_lossy();
            match name.parse::<i32>() {
                Ok(id) => Ok(OwnedResourceSpecifier::Broker(id)),
                Err(_) => Err(KafkaError::AdminOpCreation(format!(
                    "bogus broker ID in kafka response: {}",
                    name
                ))),
            }
        }
        _ => Err(KafkaError::AdminOpCreation(format!(
            "bogus resource type in kafka response: {:?}",
            typ
        ))),
    }
}

fn extract_config_source(config_source: RDKafkaConfigSource) -> KafkaResult<ConfigSource> {
    match config_source {
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_UNKNOWN_CONFIG => Ok(ConfigSource::Unknown),
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_DYNAMIC_TOPIC_CONFIG => {
            Ok(ConfigSource::DynamicTopic)
        }
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_DYNAMIC_BROKER_CONFIG => {
            Ok(ConfigSource::DynamicBroker)
        }
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_DYNAMIC_DEFAULT_BROKER_CONFIG => {
            Ok(ConfigSource::DynamicDefaultBroker)
        }
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_STATIC_BROKER_CONFIG => {
            Ok(ConfigSource::StaticBroker)
        }
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_DEFAULT_CONFIG => Ok(ConfigSource::Default),
        RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_GROUP_CONFIG => Ok(ConfigSource::DynamicGroup),
        _ => Err(KafkaError::AdminOpCreation(format!(
            "bogus config source type in kafka response: {:?}",
            config_source,
        ))),
    }
}

struct DescribeConfigsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DescribeConfigsFuture {
    type Output = KafkaResult<Vec<ConfigResourceResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DescribeConfigs_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "describe configs request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let resources = unsafe { rdsys::rd_kafka_DescribeConfigs_result_resources(res, &mut n) };
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let resource = unsafe { *resources.add(i) };
            let specifier = extract_config_specifier(resource)?;
            let mut entries_out = Vec::new();
            let mut n = 0;
            let entries = unsafe { rdsys::rd_kafka_ConfigResource_configs(resource, &mut n) };
            for j in 0..n {
                let entry = unsafe { *entries.add(j) };
                let name = unsafe { cstr_to_owned(rdsys::rd_kafka_ConfigEntry_name(entry)) };
                let value = unsafe {
                    let value = rdsys::rd_kafka_ConfigEntry_value(entry);
                    if value.is_null() {
                        None
                    } else {
                        Some(cstr_to_owned(value))
                    }
                };
                entries_out.push(ConfigEntry {
                    name,
                    value,
                    source: extract_config_source(unsafe {
                        rdsys::rd_kafka_ConfigEntry_source(entry)
                    })?,
                    is_read_only: unsafe { rdsys::rd_kafka_ConfigEntry_is_read_only(entry) } != 0,
                    is_default: unsafe { rdsys::rd_kafka_ConfigEntry_is_default(entry) } != 0,
                    is_sensitive: unsafe { rdsys::rd_kafka_ConfigEntry_is_sensitive(entry) } != 0,
                });
            }
            out.push(Ok(ConfigResource {
                specifier,
                entries: entries_out,
            }))
        }
        Poll::Ready(Ok(out))
    }
}

//
// Alter configs handling
//

/// The result of an individual AlterConfig operation.
pub type AlterConfigsResult =
    Result<OwnedResourceSpecifier, (OwnedResourceSpecifier, RDKafkaErrorCode)>;

/// Configuration for an AlterConfig operation.
pub struct AlterConfig<'a> {
    /// Identifies the resource to be altered.
    pub specifier: ResourceSpecifier<'a>,
    /// The configuration parameters to be updated.
    pub entries: HashMap<&'a str, &'a str>,
}

impl<'a> AlterConfig<'a> {
    /// Creates a new `AlterConfig`.
    pub fn new(specifier: ResourceSpecifier<'_>) -> AlterConfig<'_> {
        AlterConfig {
            specifier,
            entries: HashMap::new(),
        }
    }

    /// Sets the configuration parameter named `key` to the specified `value`.
    pub fn set(mut self, key: &'a str, value: &'a str) -> AlterConfig<'a> {
        self.entries.insert(key, value);
        self
    }

    fn to_native(&self, err_buf: &mut ErrBuf) -> KafkaResult<NativeConfigResource> {
        let (name, typ) = match self.specifier {
            ResourceSpecifier::Topic(name) => (
                CString::new(name)?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_TOPIC,
            ),
            ResourceSpecifier::Group(name) => (
                CString::new(name)?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_GROUP,
            ),
            ResourceSpecifier::Broker(id) => (
                CString::new(format!("{}", id))?,
                RDKafkaResourceType::RD_KAFKA_RESOURCE_BROKER,
            ),
        };
        // N.B.: we wrap config immediately, so that it is destroyed via the
        // NativeNewTopic's Drop implementation if config installation fails.
        let config = unsafe {
            NativeConfigResource::from_ptr(rdsys::rd_kafka_ConfigResource_new(typ, name.as_ptr()))
                .unwrap()
        };
        for (key, val) in &self.entries {
            let key_c = CString::new(*key)?;
            let val_c = CString::new(*val)?;
            let res = unsafe {
                rdsys::rd_kafka_ConfigResource_set_config(
                    config.ptr(),
                    key_c.as_ptr(),
                    val_c.as_ptr(),
                )
            };
            check_rdkafka_invalid_arg(res, err_buf)?;
        }
        Ok(config)
    }
}

struct AlterConfigsFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for AlterConfigsFuture {
    type Output = KafkaResult<Vec<AlterConfigsResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_AlterConfigs_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "alter configs request received response of incorrect type ({})",
                typ
            ))));
        }
        let mut n = 0;
        let resources = unsafe { rdsys::rd_kafka_AlterConfigs_result_resources(res, &mut n) };
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let resource = unsafe { *resources.add(i) };
            let specifier = extract_config_specifier(resource)?;
            out.push(Ok(specifier));
        }
        Poll::Ready(Ok(out))
    }
}

//
// Types shared by the describe operations
//

/// A Kafka broker, as reported in the result of an admin operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    id: i32,
    host: Option<String>,
    port: Option<u16>,
    rack: Option<String>,
}

impl Node {
    /// Returns the ID of the broker.
    pub fn id(&self) -> i32 {
        self.id
    }

    /// Returns the host name of the broker.
    ///
    /// Returns `None` if the broker was missing from the cluster metadata in
    /// the response, for example because it is offline.
    pub fn host(&self) -> Option<&str> {
        self.host.as_deref()
    }

    /// Returns the port of the broker.
    ///
    /// Returns `None` in the same cases as [`Node::host`].
    pub fn port(&self) -> Option<u16> {
        self.port
    }

    /// Returns the rack of the broker, if it has one.
    pub fn rack(&self) -> Option<&str> {
        self.rack.as_deref()
    }
}

/// An operation that Kafka ACLs control, as reported in the authorized
/// operations of a topic or cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AclOperation {
    /// An operation that this version of the client does not recognize.
    Unknown,
    /// Any operation. Only used in filters.
    Any,
    /// All operations.
    All,
    /// Reading from a resource, such as consuming from a topic.
    Read,
    /// Writing to a resource, such as producing to a topic.
    Write,
    /// Creating a resource.
    Create,
    /// Deleting a resource.
    Delete,
    /// Altering a resource.
    Alter,
    /// Describing a resource.
    Describe,
    /// Performing inter-broker actions on the cluster.
    ClusterAction,
    /// Describing the configuration of a resource.
    DescribeConfigs,
    /// Altering the configuration of a resource.
    AlterConfigs,
    /// Producing idempotently.
    IdempotentWrite,
}

impl AclOperation {
    /// Converts an operation value reported by librdkafka.
    ///
    /// The value is taken as an integer rather than as the bindgen enum:
    /// a librdkafka newer than these bindings could report a value the enum
    /// does not define, and holding such a value in the enum would be
    /// undefined behaviour.
    fn from_native(operation: u32) -> AclOperation {
        use rdsys::rd_kafka_AclOperation_t::*;
        const OPERATIONS: [(rdsys::rd_kafka_AclOperation_t, AclOperation); 12] = [
            (RD_KAFKA_ACL_OPERATION_ANY, AclOperation::Any),
            (RD_KAFKA_ACL_OPERATION_ALL, AclOperation::All),
            (RD_KAFKA_ACL_OPERATION_READ, AclOperation::Read),
            (RD_KAFKA_ACL_OPERATION_WRITE, AclOperation::Write),
            (RD_KAFKA_ACL_OPERATION_CREATE, AclOperation::Create),
            (RD_KAFKA_ACL_OPERATION_DELETE, AclOperation::Delete),
            (RD_KAFKA_ACL_OPERATION_ALTER, AclOperation::Alter),
            (RD_KAFKA_ACL_OPERATION_DESCRIBE, AclOperation::Describe),
            (
                RD_KAFKA_ACL_OPERATION_CLUSTER_ACTION,
                AclOperation::ClusterAction,
            ),
            (
                RD_KAFKA_ACL_OPERATION_DESCRIBE_CONFIGS,
                AclOperation::DescribeConfigs,
            ),
            (
                RD_KAFKA_ACL_OPERATION_ALTER_CONFIGS,
                AclOperation::AlterConfigs,
            ),
            (
                RD_KAFKA_ACL_OPERATION_IDEMPOTENT_WRITE,
                AclOperation::IdempotentWrite,
            ),
        ];
        OPERATIONS
            .iter()
            .find(|(native, _)| *native as u32 == operation)
            .map_or(AclOperation::Unknown, |&(_, operation)| operation)
    }
}

/// Applies `f` to each entry of a C array of `n` pointers, skipping null
/// entries.
///
/// librdkafka can leave null entries in result arrays. For example, it places
/// each topic description at the index of the topic in the request, so a
/// topic that the broker left out of its response leaves a null entry.
unsafe fn collect_ptr_array<T, U>(
    ptrs: *const *const T,
    n: usize,
    f: impl Fn(*const T) -> U,
) -> Vec<U> {
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let ptr = *ptrs.add(i);
        if !ptr.is_null() {
            out.push(f(ptr));
        }
    }
    out
}

unsafe fn opt_cstr_to_owned(cstr: *const c_char) -> Option<String> {
    if cstr.is_null() {
        None
    } else {
        Some(cstr_to_owned(cstr))
    }
}

unsafe fn build_node(node: *const rdsys::rd_kafka_Node_t) -> Node {
    // librdkafka leaves the host null, and the port 0, for a broker that is
    // missing from the cluster metadata.
    let host = opt_cstr_to_owned(rdsys::rd_kafka_Node_host(node));
    let port = host.as_ref().map(|_| rdsys::rd_kafka_Node_port(node));
    Node {
        id: rdsys::rd_kafka_Node_id(node),
        host,
        port,
        rack: opt_cstr_to_owned(rdsys::rd_kafka_Node_rack(node)),
    }
}

/// Copies the authorized operations of a topic or cluster. librdkafka returns
/// null if they were not requested, in which case `n` is not meaningful.
unsafe fn build_acl_operations(
    operations: *const rdsys::rd_kafka_AclOperation_t,
    n: usize,
) -> Option<Vec<AclOperation>> {
    if operations.is_null() {
        return None;
    }
    // Read the values as integers. See `AclOperation::from_native`.
    let operations = operations.cast::<u32>();
    Some(
        (0..n)
            .map(|i| AclOperation::from_native(*operations.add(i)))
            .collect(),
    )
}

//
// Describe topics handling
//

/// The result of describing an individual topic with
/// [`AdminClient::describe_topics`].
pub type TopicDescriptionResult = Result<TopicDescription, (String, RDKafkaErrorCode)>;

/// A Kafka UUID, such as a topic ID.
///
/// `Display` formats the UUID the way Kafka does: 22 characters of URL-safe
/// base64 without padding, as printed by `kafka-topics.sh --describe`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Uuid {
    most_significant_bits: i64,
    least_significant_bits: i64,
}

impl Uuid {
    /// Creates a UUID from its most and least significant 64 bits, the same
    /// representation as Kafka's Java `Uuid` class.
    pub const fn new(most_significant_bits: i64, least_significant_bits: i64) -> Uuid {
        Uuid {
            most_significant_bits,
            least_significant_bits,
        }
    }

    /// Returns the most significant 64 bits of the UUID.
    pub const fn most_significant_bits(self) -> i64 {
        self.most_significant_bits
    }

    /// Returns the least significant 64 bits of the UUID.
    pub const fn least_significant_bits(self) -> i64 {
        self.least_significant_bits
    }

    /// Returns the 16 bytes of the UUID in big-endian order, as Kafka sends
    /// them on the wire.
    pub const fn to_bytes(self) -> [u8; 16] {
        self.to_u128().to_be_bytes()
    }

    const fn to_u128(self) -> u128 {
        ((self.most_significant_bits as u64 as u128) << 64)
            | self.least_significant_bits as u64 as u128
    }

    /// Copies a UUID owned by librdkafka. librdkafka uses the all-zero UUID to
    /// mean that there is no UUID, which is returned as `None`.
    unsafe fn from_native(uuid: *const rdsys::rd_kafka_Uuid_t) -> Option<Uuid> {
        if uuid.is_null() {
            return None;
        }
        let uuid = Uuid::new(
            rdsys::rd_kafka_Uuid_most_significant_bits(uuid),
            rdsys::rd_kafka_Uuid_least_significant_bits(uuid),
        );
        (uuid != Uuid::new(0, 0)).then_some(uuid)
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // This is not delegated to `rd_kafka_Uuid_base64str`, which uses the
        // standard base64 alphabet (`+` and `/`) rather than Kafka's URL-safe
        // one, and which caches its result by writing through a const pointer.
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let bits = self.to_u128();
        let mut out = [0u8; 22];
        // Each character encodes 6 bits, most significant first. 128 bits fill
        // 21 characters with 2 bits left over, which the last character holds
        // followed by 4 zero bits.
        for (i, c) in out[..21].iter_mut().enumerate() {
            *c = ALPHABET[((bits >> (122 - 6 * i)) & 0x3f) as usize];
        }
        out[21] = ALPHABET[((bits & 0x3) << 4) as usize];
        f.pad(std::str::from_utf8(&out).map_err(|_| fmt::Error)?)
    }
}

impl fmt::Debug for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Uuid({})", self)
    }
}

/// A topic, as described by [`AdminClient::describe_topics`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicDescription {
    name: String,
    topic_id: Option<Uuid>,
    is_internal: bool,
    partitions: Vec<TopicPartitionInfo>,
    authorized_operations: Option<Vec<AclOperation>>,
}

impl TopicDescription {
    /// Returns the name of the topic.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the ID of the topic.
    ///
    /// Returns `None` if the broker did not report a topic ID, which is the
    /// case for brokers older than Kafka 2.8.
    pub fn topic_id(&self) -> Option<Uuid> {
        self.topic_id
    }

    /// Returns whether the topic is internal to Kafka, such as
    /// `__consumer_offsets`.
    pub fn is_internal(&self) -> bool {
        self.is_internal
    }

    /// Returns the partitions of the topic.
    pub fn partitions(&self) -> &[TopicPartitionInfo] {
        &self.partitions
    }

    /// Returns the operations that the client is authorized to perform on the
    /// topic.
    ///
    /// Returns `None` unless the request was made with
    /// [`AdminOptions::include_authorized_operations`].
    pub fn authorized_operations(&self) -> Option<&[AclOperation]> {
        self.authorized_operations.as_deref()
    }
}

/// A partition of a topic, as described by [`AdminClient::describe_topics`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicPartitionInfo {
    partition: i32,
    leader: Option<Node>,
    replicas: Vec<Node>,
    isr: Vec<Node>,
}

impl TopicPartitionInfo {
    /// Returns the ID of the partition.
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Returns the broker that leads the partition, or `None` if the
    /// partition has no leader.
    pub fn leader(&self) -> Option<&Node> {
        self.leader.as_ref()
    }

    /// Returns the brokers that hold a replica of the partition.
    pub fn replicas(&self) -> &[Node] {
        &self.replicas
    }

    /// Returns the replicas of the partition that are in sync with the
    /// leader.
    pub fn isr(&self) -> &[Node] {
        &self.isr
    }
}

type NativeTopicCollection = NativePtr<rdsys::rd_kafka_TopicCollection_t>;

unsafe impl KafkaDrop for rdsys::rd_kafka_TopicCollection_t {
    const TYPE: &'static str = "topic collection";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_TopicCollection_destroy;
}

unsafe fn build_topic_partition_info(
    partition: *const rdsys::rd_kafka_TopicPartitionInfo_t,
) -> TopicPartitionInfo {
    let leader = rdsys::rd_kafka_TopicPartitionInfo_leader(partition);
    let mut n = 0;
    let replicas = rdsys::rd_kafka_TopicPartitionInfo_replicas(partition, &mut n);
    let replicas = collect_ptr_array(replicas, n, |node| build_node(node));
    let isr = rdsys::rd_kafka_TopicPartitionInfo_isr(partition, &mut n);
    let isr = collect_ptr_array(isr, n, |node| build_node(node));
    TopicPartitionInfo {
        partition: rdsys::rd_kafka_TopicPartitionInfo_partition(partition),
        leader: (!leader.is_null()).then(|| build_node(leader)),
        replicas,
        isr,
    }
}

unsafe fn build_topic_description(
    topic: *const rdsys::rd_kafka_TopicDescription_t,
) -> TopicDescriptionResult {
    let name = cstr_to_owned(rdsys::rd_kafka_TopicDescription_name(topic));
    // The error belongs to the topic description, so only its code is copied
    // out. Wrapping it in an `RDKafkaError` would free it a second time.
    let err = rdsys::rd_kafka_TopicDescription_error(topic);
    if !err.is_null() {
        return Err((name, rdsys::rd_kafka_error_code(err).into()));
    }
    let mut n = 0;
    let partitions = rdsys::rd_kafka_TopicDescription_partitions(topic, &mut n);
    let partitions = collect_ptr_array(partitions, n, |partition| {
        build_topic_partition_info(partition)
    });
    let mut n = 0;
    let operations = rdsys::rd_kafka_TopicDescription_authorized_operations(topic, &mut n);
    Ok(TopicDescription {
        name,
        topic_id: Uuid::from_native(rdsys::rd_kafka_TopicDescription_topic_id(topic)),
        is_internal: rdsys::rd_kafka_TopicDescription_is_internal(topic) != 0,
        partitions,
        authorized_operations: build_acl_operations(operations, n),
    })
}

unsafe fn build_topic_descriptions(
    topics: *const *const rdsys::rd_kafka_TopicDescription_t,
    n: usize,
    topic_count: usize,
) -> KafkaResult<Vec<TopicDescriptionResult>> {
    // Trailing omissions shorten the array; other omissions leave null entries.
    if n != topic_count {
        return Err(KafkaError::AdminOp(RDKafkaErrorCode::BadMessage));
    }
    let topics = collect_ptr_array(topics, n, |topic| build_topic_description(topic));
    if topics.len() != topic_count {
        return Err(KafkaError::AdminOp(RDKafkaErrorCode::BadMessage));
    }
    Ok(topics)
}

struct DescribeTopicsFuture {
    rx: oneshot::Receiver<NativeEvent>,
    topic_count: usize,
}

impl Future for DescribeTopicsFuture {
    type Output = KafkaResult<Vec<TopicDescriptionResult>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DescribeTopics_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "describe topics request received response of incorrect type ({})",
                typ
            ))));
        }
        // The descriptions are owned by `event`, so they are copied out before
        // it is dropped.
        let mut n = 0;
        let topics = unsafe {
            let topics = rdsys::rd_kafka_DescribeTopics_result_topics(res, &mut n);
            build_topic_descriptions(topics, n, self.topic_count)
        };
        Poll::Ready(topics)
    }
}

//
// Describe cluster handling
//

/// A cluster, as described by [`AdminClient::describe_cluster`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterDescription {
    cluster_id: Option<String>,
    controller: Option<Node>,
    nodes: Vec<Node>,
    authorized_operations: Option<Vec<AclOperation>>,
}

impl ClusterDescription {
    /// Returns the ID of the cluster, or `None` if the broker did not report
    /// one.
    pub fn cluster_id(&self) -> Option<&str> {
        self.cluster_id.as_deref()
    }

    /// Returns the controller of the cluster, or `None` if the cluster
    /// currently has no controller.
    ///
    /// Brokers in a KRaft cluster report a random live broker here rather
    /// than the active KRaft controller, which clients connected to brokers
    /// cannot reach.
    pub fn controller(&self) -> Option<&Node> {
        self.controller.as_ref()
    }

    /// Returns the brokers in the cluster.
    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    /// Returns the operations that the client is authorized to perform on the
    /// cluster.
    ///
    /// Returns `None` unless the request was made with
    /// [`AdminOptions::include_authorized_operations`].
    pub fn authorized_operations(&self) -> Option<&[AclOperation]> {
        self.authorized_operations.as_deref()
    }
}

unsafe fn build_cluster_description(
    res: *const rdsys::rd_kafka_DescribeCluster_result_t,
) -> ClusterDescription {
    let mut n = 0;
    let nodes = rdsys::rd_kafka_DescribeCluster_result_nodes(res, &mut n);
    let nodes = collect_ptr_array(nodes, n, |node| build_node(node));
    let mut n = 0;
    let operations = rdsys::rd_kafka_DescribeCluster_result_authorized_operations(res, &mut n);
    // librdkafka leaves the controller null when the cluster has none.
    let controller = rdsys::rd_kafka_DescribeCluster_result_controller(res);
    ClusterDescription {
        cluster_id: opt_cstr_to_owned(rdsys::rd_kafka_DescribeCluster_result_cluster_id(res)),
        controller: (!controller.is_null()).then(|| build_node(controller)),
        nodes,
        authorized_operations: build_acl_operations(operations, n),
    }
}

struct DescribeClusterFuture {
    rx: oneshot::Receiver<NativeEvent>,
}

impl Future for DescribeClusterFuture {
    type Output = KafkaResult<ClusterDescription>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let event = ready!(self.rx.poll_unpin(cx)).map_err(|_| KafkaError::Canceled)?;
        event.check_error()?;
        let res = unsafe { rdsys::rd_kafka_event_DescribeCluster_result(event.ptr()) };
        if res.is_null() {
            let typ = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
            return Poll::Ready(Err(KafkaError::AdminOpCreation(format!(
                "describe cluster request received response of incorrect type ({})",
                typ
            ))));
        }
        // The description is owned by `event`, so it is copied out before the
        // event is dropped.
        Poll::Ready(Ok(unsafe { build_cluster_description(res) }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocking::MockCluster;

    #[test]
    fn test_group_config_source() {
        let source = RDKafkaConfigSource::RD_KAFKA_CONFIG_SOURCE_GROUP_CONFIG;
        let source = extract_config_source(source).unwrap();
        assert_eq!(source, ConfigSource::DynamicGroup);
    }

    #[test]
    fn test_uuid_display() {
        // Expected strings computed independently with Python's
        // `base64.urlsafe_b64encode`, with the padding removed.
        let cases = [
            (Uuid::new(0, 0), "AAAAAAAAAAAAAAAAAAAAAA"),
            // Kafka's `Uuid.METADATA_TOPIC_ID`.
            (Uuid::new(0, 1), "AAAAAAAAAAAAAAAAAAAAAQ"),
            // Every 6-bit group is 0b111111 (`_`) or, for the last
            // character, 0b110000 (`w`).
            (Uuid::new(-1, -1), "_____________________w"),
            (
                Uuid::new(0x0123_4567_89ab_cdef, 0x7edc_ba98_7654_3210),
                "ASNFZ4mrze9-3LqYdlQyEA",
            ),
            (
                Uuid::new(0xfbef_bef8_0000_0000_u64 as i64, 0),
                "-----AAAAAAAAAAAAAAAAA",
            ),
        ];
        for (uuid, expected) in cases {
            assert_eq!(uuid.to_string(), expected, "{:?}", uuid.to_bytes());
        }
        assert_eq!(
            format!("{:?}", Uuid::new(0, 1)),
            "Uuid(AAAAAAAAAAAAAAAAAAAAAQ)"
        );
    }

    #[test]
    fn test_uuid_display_matches_librdkafka_modulo_alphabet() {
        let cases = [
            (0, 0),
            (0, 1),
            (-1, -1),
            (0x0123_4567_89ab_cdef, 0x7edc_ba98_7654_3210),
            (i64::MIN, i64::MAX),
            (0x6f3d_8a2c_1b4e_9d70, -0x2a5b_c3d4_e5f6_0718),
        ];
        for (msb, lsb) in cases {
            let native = unsafe { rdsys::rd_kafka_Uuid_new(msb, lsb) };
            let rdkafka_str = unsafe { cstr_to_owned(rdsys::rd_kafka_Uuid_base64str(native)) };
            unsafe { rdsys::rd_kafka_Uuid_destroy(native) };
            let expected = rdkafka_str.replace('+', "-").replace('/', "_");
            assert_eq!(Uuid::new(msb, lsb).to_string(), expected);
        }
    }

    #[test]
    fn test_uuid_bits_and_bytes() {
        let uuid = Uuid::new(0x0123_4567_89ab_cdef, -2);
        assert_eq!(uuid.most_significant_bits(), 0x0123_4567_89ab_cdef);
        assert_eq!(uuid.least_significant_bits(), -2);
        assert_eq!(
            uuid.to_bytes(),
            [
                0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                0xff, 0xfe
            ]
        );
    }

    #[test]
    fn test_acl_operations_from_native() {
        use rdsys::rd_kafka_AclOperation_t::*;
        // 13 is `RD_KAFKA_ACL_OPERATION__CNT` and 99 is not a valid value at
        // all. Both must map to `Unknown` without being read as the enum.
        let raw = [
            RD_KAFKA_ACL_OPERATION_READ as u32,
            RD_KAFKA_ACL_OPERATION_DESCRIBE as u32,
            RD_KAFKA_ACL_OPERATION_IDEMPOTENT_WRITE as u32,
            RD_KAFKA_ACL_OPERATION_UNKNOWN as u32,
            13,
            99,
        ];
        let operations = unsafe { build_acl_operations(raw.as_ptr().cast(), raw.len()) };
        assert_eq!(
            operations,
            Some(vec![
                AclOperation::Read,
                AclOperation::Describe,
                AclOperation::IdempotentWrite,
                AclOperation::Unknown,
                AclOperation::Unknown,
                AclOperation::Unknown,
            ])
        );

        // Null means that the operations were not requested, whatever the
        // count says.
        assert_eq!(
            unsafe { build_acl_operations(std::ptr::null(), usize::MAX) },
            None
        );
        assert_eq!(
            unsafe { build_acl_operations(raw.as_ptr().cast(), 0) },
            Some(vec![])
        );
    }

    fn mock_admin_client(
        mock_cluster: &MockCluster<'_, impl ClientContext>,
    ) -> AdminClient<DefaultClientContext> {
        ClientConfig::new()
            .set("bootstrap.servers", mock_cluster.bootstrap_servers())
            .create()
            .expect("admin client creation failed")
    }

    #[tokio::test]
    async fn test_describe_topics() {
        let mock_cluster = MockCluster::new(3).unwrap();
        mock_cluster.create_topic("topic-a", 3, 2).unwrap();
        mock_cluster.create_topic("topic-b", 1, 1).unwrap();
        let admin_client = mock_admin_client(&mock_cluster);
        // librdkafka sends DescribeTopics to the controller by default, but
        // the mock cluster reports a controller ID of 0 while its brokers are
        // numbered from 1, so the request would wait for a controller until it
        // timed out. Send it to a specific broker instead.
        let opts = AdminOptions::new()
            .broker_id(1)
            .request_timeout(Some(Duration::from_secs(30)));

        let res = admin_client
            .describe_topics(&["topic-b", "missing", "topic-a"], &opts)
            .await
            .expect("describe topics failed");
        assert_eq!(res.len(), 3);

        let topic_b = res[0].as_ref().expect("topic-b should be described");
        assert_eq!(topic_b.name(), "topic-b");
        assert_eq!(topic_b.partitions().len(), 1);

        assert_eq!(
            res[1],
            Err(("missing".into(), RDKafkaErrorCode::UnknownTopicOrPartition))
        );

        let topic_a = res[2].as_ref().expect("topic-a should be described");
        assert_eq!(topic_a.name(), "topic-a");
        assert!(!topic_a.is_internal());
        assert_eq!(topic_a.authorized_operations(), None);
        let mut partition_ids = topic_a
            .partitions()
            .iter()
            .map(|p| p.partition())
            .collect::<Vec<_>>();
        partition_ids.sort();
        assert_eq!(partition_ids, [0, 1, 2]);
        for partition in topic_a.partitions() {
            assert_eq!(partition.replicas().len(), 2);
            let leader = partition.leader().expect("partition should have a leader");
            assert!(leader.host().is_some());
            assert!(leader.port().is_some());
            assert!(partition.replicas().iter().any(|r| r.id() == leader.id()));
        }

        // The topic IDs are set, distinct, and stable across requests.
        let id_a = topic_a.topic_id().expect("topic-a should have an ID");
        let id_b = topic_b.topic_id().expect("topic-b should have an ID");
        assert_ne!(id_a, id_b);
        assert_eq!(id_a.to_string().len(), 22);
        let res = admin_client
            .describe_topics(&["topic-a"], &opts)
            .await
            .expect("describe topics failed");
        assert_eq!(res[0].as_ref().unwrap().topic_id(), Some(id_a));
    }

    #[tokio::test]
    async fn test_describe_topics_incomplete_response() {
        let mock_cluster = MockCluster::new(1).unwrap();
        let admin_client = mock_admin_client(&mock_cluster);
        // See `test_describe_topics` for why a broker is specified.
        let opts = AdminOptions::new()
            .broker_id(1)
            .request_timeout(Some(Duration::from_secs(30)));
        let event = admin_client
            .describe_topics_inner(&["a", "b", "c"], &opts)
            .unwrap()
            .await
            .unwrap();
        event.check_error().unwrap();
        let res = unsafe { rdsys::rd_kafka_event_DescribeTopics_result(event.ptr()) };
        assert!(!res.is_null());
        let mut n = 0;
        let topics = unsafe { rdsys::rd_kafka_DescribeTopics_result_topics(res, &mut n) };
        assert_eq!(n, 3);
        let topics = unsafe { std::slice::from_raw_parts(topics, n) };

        // librdkafka represents an omitted topic by a null entry, or by a
        // shorter array if the topic was last in the request.
        for missing in 0..n {
            let mut incomplete = topics.to_vec();
            incomplete[missing] = std::ptr::null();
            assert_eq!(
                unsafe { build_topic_descriptions(incomplete.as_ptr(), n, n) },
                Err(KafkaError::AdminOp(RDKafkaErrorCode::BadMessage)),
                "missing topic at index {}",
                missing
            );
        }
        assert_eq!(
            unsafe { build_topic_descriptions(topics.as_ptr(), n - 1, n) },
            Err(KafkaError::AdminOp(RDKafkaErrorCode::BadMessage))
        );
        assert_eq!(
            unsafe { build_topic_descriptions(std::ptr::null(), 0, n) },
            Err(KafkaError::AdminOp(RDKafkaErrorCode::BadMessage))
        );
    }

    #[tokio::test]
    async fn test_describe_topics_invalid_requests() {
        let mock_cluster = MockCluster::new(1).unwrap();
        let admin_client = mock_admin_client(&mock_cluster);
        let opts = AdminOptions::new();

        let res = admin_client.describe_topics(&[], &opts).await;
        assert_eq!(res, Ok(vec![]));

        let res = admin_client.describe_topics(&["a", "a"], &opts).await;
        assert_eq!(
            res,
            Err(KafkaError::AdminOp(RDKafkaErrorCode::InvalidArgument))
        );

        let res = admin_client.describe_topics(&[""], &opts).await;
        assert_eq!(
            res,
            Err(KafkaError::AdminOp(RDKafkaErrorCode::InvalidArgument))
        );

        let res = admin_client.describe_topics(&["a\0b"], &opts).await;
        assert!(matches!(res, Err(KafkaError::Nul(_))), "{:?}", res);
    }

    #[tokio::test]
    async fn test_describe_topics_leaderless_partition() {
        let mock_cluster = MockCluster::new(3).unwrap();
        mock_cluster.create_topic("topic", 3, 3).unwrap();
        mock_cluster.partition_leader("topic", 1, None).unwrap();
        let admin_client = mock_admin_client(&mock_cluster);
        // See `test_describe_topics` for why a broker is specified.
        let opts = AdminOptions::new()
            .broker_id(1)
            .request_timeout(Some(Duration::from_secs(30)));

        let res = admin_client
            .describe_topics(&["topic"], &opts)
            .await
            .expect("describe topics failed");
        let topic = res[0].as_ref().expect("topic should be described");
        for partition in topic.partitions() {
            assert_eq!(
                partition.leader().is_none(),
                partition.partition() == 1,
                "unexpected leader for partition {}",
                partition.partition()
            );
        }
    }

    #[tokio::test]
    async fn test_describe_cluster() {
        let mock_cluster = MockCluster::new(3).unwrap();
        let admin_client = mock_admin_client(&mock_cluster);
        // See `test_describe_topics` for why a broker is specified.
        let opts = AdminOptions::new()
            .broker_id(1)
            .request_timeout(Some(Duration::from_secs(30)));

        let cluster = admin_client
            .describe_cluster(&opts)
            .await
            .expect("describe cluster failed");
        assert!(
            cluster.cluster_id().is_some_and(|id| !id.is_empty()),
            "{:?}",
            cluster.cluster_id()
        );
        let mut node_ids = cluster.nodes().iter().map(|n| n.id()).collect::<Vec<_>>();
        node_ids.sort();
        assert_eq!(node_ids, [1, 2, 3]);
        for node in cluster.nodes() {
            assert!(node.host().is_some(), "{:?}", node);
            assert!(node.port().is_some(), "{:?}", node);
        }
        assert_eq!(cluster.authorized_operations(), None);

        // The mock cluster reports controller ID 0, which none of its brokers
        // have, so librdkafka knows the controller's ID but not its address.
        // This exercises the handling of a node whose host is null.
        let controller = cluster.controller().expect("controller should be set");
        assert_eq!(controller.id(), 0);
        assert_eq!(controller.host(), None);
        assert_eq!(controller.port(), None);

        // The mock cluster never reports authorized operations, but this
        // checks that the option is accepted.
        let opts = opts.include_authorized_operations(true);
        let cluster = admin_client
            .describe_cluster(&opts)
            .await
            .expect("describe cluster failed");
        assert_eq!(cluster.authorized_operations(), None);
    }
}
