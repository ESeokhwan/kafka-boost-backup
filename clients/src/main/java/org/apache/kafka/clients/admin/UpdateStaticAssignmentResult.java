//hg! api추가 

package org.apache.kafka.clients.admin;

import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.annotation.InterfaceStability;

/**
 * The result of the updateStaticAssignment call.
 */
@InterfaceStability.Evolving
public class UpdateStaticAssignmentResult {
    private final KafkaFuture<Void> future;

    UpdateStaticAssignmentResult(KafkaFuture<Void> future) {
        this.future = future;
    }

    /**
     * 등록이 완료될 때까지 기다릴 수 있는 Future를 반환합니다.
     */
    public KafkaFuture<Void> all() {
        return future;
    }
}