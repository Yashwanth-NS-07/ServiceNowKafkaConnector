package com.github.yashwanth.kafka.connect.servicenow.source;

import com.github.yashwanth.kafka.connect.servicenow.internal.ServiceNowClient;
import com.github.yashwanth.kafka.connect.servicenow.utils.TableId;
import com.github.yashwanth.kafka.connect.servicenow.utils.Version;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ServiceNowSourceTask extends SourceTask {
    private static final Logger log = LoggerFactory.getLogger(ServiceNowSourceTask.class);
    private static final int MAX_RETRIES = 5; // TODO: need to implement retry.attemps property
    private static final long BASE_BACKOFF_MS = 1000L;
    private static final long MAX_BACKOFF_MS = 30000L;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private ServiceNowClient client;
    private final PriorityQueue<TableQuerier> queue =
            new PriorityQueue<>(Comparator.comparingLong(TableQuerier::getNextQueryAt));
    private final CountDownLatch stopLatch = new CountDownLatch(1);

   @Override
    public void start(Map<String, String> props) {
        log.info("Starting ServiceNow source task");
        ServiceNowSourceConfig config = new ServiceNowSourceConfig(props);

        List<TableId> tableIdList = TableId.getTableIds(
                config.getString(ServiceNowSourceConfig.SERVICENOW_TABLE_NAMES_CONFIG)
        );
        for (TableId tableId : tableIdList) {
            ServiceNowSourceTableConfig tableConfig = getTableConfig(tableId, props);
            TableQuerier querier = new TableQuerier(tableConfig, this.context.offsetStorageReader(), 0);
            queue.add(querier);
        }

        client = ServiceNowClient.getServiceNowClient(config);
        log.info("ServiceNow client created");
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (!running.get()) {
            log.info("Task is stopped, returning");
            return Collections.emptyList();
        }
        TableQuerier querier = queue.peek();
        if (querier == null) {
            throw new ConnectException("No tables found to query");
        }

        long now = System.currentTimeMillis();
        long nextQueryAt = querier.getNextQueryAt();
        if (nextQueryAt > now) {
            log.trace("No tables are ready to be polled. Sleeping for a bit and returning.");
            // wakes immediately when stop() counts down the latch
            stopLatch.await(Math.min(5000L, nextQueryAt - now), TimeUnit.MILLISECONDS);
            return Collections.emptyList();
            // you might be having doubt on why I am not sleeping for longer than 5 seconds, because
            // offset commit is happening in this main thread in connect worker task and commit won't
            // happen if this is sleeping for longer when exactly once support is not configured in the
            // connect worker. So it's a workaround.
        }

        queue.poll();
        try {
            List<SourceRecord> records = querier.query(client);
            querier.resetFailures();
            return records;
        } catch (RetriableException re) {
            int failures = querier.recordFailure();
            if (failures > MAX_RETRIES) {
                throw new ConnectException("Giving up on table " + querier.getTableName() + " after " + failures + " consecutive failures", re);
            }
            long backoff = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS << (failures - 1));
            querier.setNextQueryAt(System.currentTimeMillis() + backoff);
            log.warn("Retriable failure {}/{} querying table {}, retrying in {} ms", failures, MAX_RETRIES, querier.getTableName(), backoff, re);
            return Collections.emptyList();
        } finally {
            // re-add even on failure so the table isn't lost;
            // nextQueryAt must be updated by query() if records received is less than batch.size
            queue.add(querier);
        }
    }


    @Override
    public void stop() {
        log.info("Stoping ServiceNow source task...");
        running.set(false);
        stopLatch.countDown();
        if(client != null) {
            client.close();
            client = null;
        }
    }

    private ServiceNowSourceTableConfig getTableConfig(TableId tableId, Map<String, String> props) {
       ConfigDef combinedConfigDef = new ConfigDef(ServiceNowSourceConfig.CONFIG_DEF);
        ConfigDef tableConfigDef = ServiceNowSourceTableConfig.getTableConfigDef(tableId);
        Map<String, ConfigDef.ConfigKey> tableConfigKeys = tableConfigDef.configKeys();

        for(Map.Entry<String, ConfigDef.ConfigKey> tableConfigKey: tableConfigKeys.entrySet()) {
            combinedConfigDef.define(tableConfigKey.getValue());
        }
        return new ServiceNowSourceTableConfig(combinedConfigDef, props, tableId);
    }

    @Override
    public String version() {
        return Version.getVersion();
    }
}
