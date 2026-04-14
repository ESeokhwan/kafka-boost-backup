package kafka.examples;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.UpdateStaticAssignmentResult;
import java.util.Properties;

public class StaticAssignmentAdminOld {
    public static void main(String[] args) {
        Properties props = new Properties();
        // 실행 중인 브로커 주소 (필요시 수정)
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "192.168.0.1:9092");

        System.out.println("--- Admin API: UpdateStaticAssignment 테스트 시작 ---");

        try (Admin admin = Admin.create(props)) {
            String targetClientId = "Platooning_Lower"; // 테스트할 ID
            // String targetClientId = "S50Hz_connector"; // 테스트할 ID
            
            // 우리가 추가한 API 호출
            UpdateStaticAssignmentResult result = admin.updateStaticAssignment(targetClientId);
            
            // 결과 대기
            result.all().get();
            
            System.out.println("성공: [" + targetClientId + "] 가 브로커의 staticClientMap에 등록되었습니다.");
        } catch (Exception e) {
            System.err.println("실패: " + e.getMessage());
            e.printStackTrace();
        }
        
	try (Admin admin = Admin.create(props)) {
            String targetClientId = "Platooning_Lowest"; // 테스트할 ID
            // String targetClientId = "S30Hz_connector"; // 테스트할 ID
            
            // 우리가 추가한 API 호출
            UpdateStaticAssignmentResult result = admin.updateStaticAssignment(targetClientId);
            
            // 결과 대기
            result.all().get();
            
            System.out.println("성공: [" + targetClientId + "] 가 브로커의 staticClientMap에 등록되었습니다.");
        } catch (Exception e) {
            System.err.println("실패: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
