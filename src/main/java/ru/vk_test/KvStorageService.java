package ru.vk_test;

import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;
import ru.main.proto.KvStorageProto;
import ru.main.proto.KvStorageServiceGrpc;

public class KvStorageService extends KvStorageServiceGrpc.KvStorageServiceImplBase {
    private final TarantoolRepository repository;

    public KvStorageService() {
        this.repository = new TarantoolRepository();
    }

    @Override
    public void put(KvStorageProto.PutRequest request,
                    StreamObserver<KvStorageProto.PutResponse> responseObserver) {
        byte[] value = request.getValue().isEmpty() ? null : request.getValue().toByteArray();

        repository.put(request.getKey(), value)
                .thenRun(() -> {
                    responseObserver.onNext(KvStorageProto.PutResponse.newBuilder().setSuccess(true).build());
                    responseObserver.onCompleted();
                })
                .exceptionally(ex -> {
                    responseObserver.onError(ex);
                    return null;
                });
    }

    @Override
    public void get(KvStorageProto.GetRequest request,
                    StreamObserver<KvStorageProto.GetResponse> responseObserver) {
        repository.get(request.getKey())
                .thenAccept(optValue -> {
                    var builder = KvStorageProto.GetResponse.newBuilder();
                    if (optValue.isPresent()) {
                        byte[] value = optValue.get();
                        // Если значение null в БД - это валидное значение, отправляем пустой ByteString
                        if (value != null) {
                            builder.setFound(true).setValue(ByteString.copyFrom(value));
                        } else {
                            // null значение в БД
                            builder.setFound(true).setValue(ByteString.EMPTY);
                        }
                    } else {
                        builder.setFound(false).setValue(ByteString.EMPTY);
                    }
                    responseObserver.onNext(builder.build());
                    responseObserver.onCompleted();
                })
                .exceptionally(ex -> {
                    responseObserver.onError(ex);
                    return null;
                });
    }

    @Override
    public void delete(KvStorageProto.DeleteRequest request,
                       StreamObserver<KvStorageProto.DeleteResponse> responseObserver) {
        repository.delete(request.getKey())
                .thenAccept(success -> {
                    responseObserver.onNext(KvStorageProto.DeleteResponse.newBuilder().setSuccess(success).build());
                    responseObserver.onCompleted();
                })
                .exceptionally(ex -> {
                    responseObserver.onError(ex);
                    return null;
                });
    }

    @Override
    public void range(KvStorageProto.RangeRequest request,
                      StreamObserver<KvStorageProto.KeyValuePair> responseObserver) {
        repository.range(request.getKeySince(), request.getKeyTo())
                .thenAccept(map -> {
                    for (var entry : map.entrySet()) {
                        responseObserver.onNext(KvStorageProto.KeyValuePair.newBuilder()
                                .setKey(entry.getKey())
                                .setValue(entry.getValue() != null ? ByteString.copyFrom(entry.getValue()) : ByteString.EMPTY)
                                .build());
                    }
                    responseObserver.onCompleted();
                })
                .exceptionally(ex -> {
                    responseObserver.onError(ex);
                    return null;
                });
    }

    @Override
    public void count(KvStorageProto.CountRequest request,
                      StreamObserver<KvStorageProto.CountResponse> responseObserver) {
        repository.count()
                .thenAccept(count -> {
                    responseObserver.onNext(KvStorageProto.CountResponse.newBuilder().setCount(count).build());
                    responseObserver.onCompleted();
                })
                .exceptionally(ex -> {
                    responseObserver.onError(ex);
                    return null;
                });
    }
}