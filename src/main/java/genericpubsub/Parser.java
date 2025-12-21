package genericpubsub;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

public class Parser {

    public static Integer ApiEventStream = 0;
    public static Integer ApiAnomalyEvent = 0;
    public static Integer BulkApiResultEvent = 0;
    public static Integer UriEventStream = 0;
    public static Integer LightningUriEventStream = 0;

    public static Map<String, Integer> Events_Count = new HashMap<>();


    public void parseRecord(GenericRecord record,String name){

        Map<String, String> temp = new HashMap<>();
        for(Schema.Field field: record.getSchema().getFields()){
            Object value = record.get(field.name());
            if(value != null){
                temp.put(field.name(), value.toString());
            }
        }
        addCount(name,1,temp);
    }

    public static void addCount(String name, Integer count,Map<String, String> rec){
        Events_Count.merge(name,count, Integer::sum);
        if(Objects.equals(name, "User_Event__e")){
            Subscribe.service.dataProcess(rec);
        }else if (Objects.equals(name, "LightningUriEventStream") || Objects.equals(name,"GuestUserAnomalyEvent") || Objects.equals(name,"ApiAnomalyEvent")){
            //Subscribe.kafka.sendLogMessage("info",name,rec, "topicLog");
            System.out.println("Not needed");
        }
        System.out.println(Events_Count.keySet());
        System.out.println(Events_Count.get(name));
    }
}
