package kafka.examples;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.UpdateStaticAssignmentResult;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class StaticAssignmentAdmin {
    public static void main(String[] args) {
        // 1. 인자 유효성 검사
        if (args.length < 2) {
            printUsage();
            System.exit(1);
        }

        // 첫 번째 인자는 브로커 주소
        String brokerUrl = args[0];

        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokerUrl);

        System.out.println("--- Admin API: UpdateStaticAssignment Tool ---");
        System.out.println("Target Broker: " + brokerUrl);

        // 2. Admin 클라이언트는 한 번만 생성하여 재사용 (Try-with-resources)
        try (Admin admin = Admin.create(props)) {
            
            // 3. 두 번째 인자부터 끝까지 순회하며 요청 처리
            for (int i = 1; i < args.length; i++) {
                String targetClientId = args[i];
                processUpdate(admin, targetClientId);
            }

        } catch (Exception e) {
            System.err.println("치명적 오류: Admin 클라이언트를 시작할 수 없습니다.");
            e.printStackTrace();
        }
    }

    // 개별 요청 처리 로직 분리
    private static void processUpdate(Admin admin, String clientId) {
        try {
            System.out.print("Processing [" + clientId + "] ... ");

            // 커스텀 API 호출
            UpdateStaticAssignmentResult result = admin.updateStaticAssignment(clientId);

            // 결과 대기 (Blocking)
            result.all().get();

            System.out.println("✅ 성공 (등록 완료)");

        } catch (ExecutionException e) {
            System.out.println("❌ 실패");
            System.err.println("   Cause: " + e.getCause().getMessage());
        } catch (InterruptedException e) {
            System.out.println("❌ 중단됨");
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            System.out.println("❌ 알 수 없는 오류");
            e.printStackTrace();
        }
    }

    private static void printUsage() {
        System.err.println("================================================================");
        System.err.println("Usage: java StaticAssignmentAdmin <Broker-URL> <Client-ID-1> [Client-ID-2 ...]");
        System.err.println("Example:");
        System.err.println("  java StaticAssignmentAdmin 192.168.0.1:9092 Platooning_Lower Platooning_Lowest");
        System.err.println("================================================================");
    }
}
