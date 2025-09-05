package org.example.heartbeat2;

import java.io.*;

/**
 * @author Administrator
 */
public class ObjectToByteArray<T> {
    // 泛型方法，将任意对象转为字节数组
    public static <T> byte[] objectToByteArray(T obj) {
        byte[] byteArray = null;
        try (ByteArrayOutputStream byteStream = new ByteArrayOutputStream();
             ObjectOutputStream objectStream = new ObjectOutputStream(byteStream)) {
            objectStream.writeObject(obj); // 将对象写入流
            byteArray = byteStream.toByteArray(); // 获取字节数组
        } catch (IOException e) {
            e.printStackTrace();
        }
        return byteArray;
    }

    // 泛型方法，将字节数组转回对象
    public static <T> T byteArrayToObject(byte[] byteArray) {
        T obj = null;
        try (ByteArrayInputStream byteStream = new ByteArrayInputStream(byteArray);
             ObjectInputStream objectStream = new ObjectInputStream(byteStream)) {
            obj = (T) objectStream.readObject(); // 反序列化对象
        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
        }
        return obj;
    }

    public static void main(String[] args) {
        // 示例对象
        String testObject = "Hello, World!";

        // 将对象转换为字节数组
        byte[] byteArray = objectToByteArray(testObject);

        // 打印字节数组
        System.out.println("Byte Array: " + java.util.Arrays.toString(byteArray));
    }
}

