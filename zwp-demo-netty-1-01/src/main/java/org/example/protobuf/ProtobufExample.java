package org.example.protobuf;


import org.example.protobuf.generated.PersonOuterClass.Person;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;

/**
 * @author Administrator
 */
public class ProtobufExample {
    public static void main(String[] args) throws IOException {
        // 创建一个 Person 对象
        Person person = Person.newBuilder()
                .setName("Alice")
                .setId(1234)
                .setEmail("alice@example.com")
                .build();

        // 将 Person 对象序列化为字节数组并写入文件
        try (FileOutputStream output = new FileOutputStream("person.data")) {
            person.writeTo(output);
        }

        // 从文件中读取序列化的数据
        try (FileInputStream input = new FileInputStream("person.data")) {
            // 反序列化数据
            Person person2 = Person.parseFrom(input);
            System.out.println(person2.getName());
            System.out.println(person2.getId());
            System.out.println(person2.getEmail());
        }
    }
}