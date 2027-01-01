package com.udb.core.authn.services.v1;

import static io.grpc.MethodDescriptor.generateFullMethodName;

/**
 * <pre>
 * ---------------------------------------------------------------------------
 * AuthnService — native and hybrid authentication for UDB-backed projects.
 * HTTP prefix: /v1/auth
 * URL conventions (Rule 07): snake_case paths, :&lt;verb&gt; custom method suffix, kebab-case query params.
 * Auth method routing is policy-driven. Typical deployments use server-side
 * sessions for browser clients, JWT for APIs/desktop/mobile clients, API keys
 * for service integrations, and external OIDC/SAML/JWT proofs for hybrid auth.
 * ---------------------------------------------------------------------------
 * </pre>
 */
@io.grpc.stub.annotations.GrpcGenerated
public final class AuthnServiceGrpc {

  private AuthnServiceGrpc() {}

  public static final java.lang.String SERVICE_NAME = "udb.core.authn.services.v1.AuthnService";

  // Static method descriptors that strictly reflect the proto.
  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateUserRequest,
      com.udb.core.authn.services.v1.CreateUserResponse> getCreateUserMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "CreateUser",
      requestType = com.udb.core.authn.services.v1.CreateUserRequest.class,
      responseType = com.udb.core.authn.services.v1.CreateUserResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateUserRequest,
      com.udb.core.authn.services.v1.CreateUserResponse> getCreateUserMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateUserRequest, com.udb.core.authn.services.v1.CreateUserResponse> getCreateUserMethod;
    if ((getCreateUserMethod = AuthnServiceGrpc.getCreateUserMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getCreateUserMethod = AuthnServiceGrpc.getCreateUserMethod) == null) {
          AuthnServiceGrpc.getCreateUserMethod = getCreateUserMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.CreateUserRequest, com.udb.core.authn.services.v1.CreateUserResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "CreateUser"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateUserRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateUserResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("CreateUser"))
              .build();
        }
      }
    }
    return getCreateUserMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetUserRequest,
      com.udb.core.authn.services.v1.GetUserResponse> getGetUserMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetUser",
      requestType = com.udb.core.authn.services.v1.GetUserRequest.class,
      responseType = com.udb.core.authn.services.v1.GetUserResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetUserRequest,
      com.udb.core.authn.services.v1.GetUserResponse> getGetUserMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetUserRequest, com.udb.core.authn.services.v1.GetUserResponse> getGetUserMethod;
    if ((getGetUserMethod = AuthnServiceGrpc.getGetUserMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetUserMethod = AuthnServiceGrpc.getGetUserMethod) == null) {
          AuthnServiceGrpc.getGetUserMethod = getGetUserMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetUserRequest, com.udb.core.authn.services.v1.GetUserResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetUser"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetUserRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetUserResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetUser"))
              .build();
        }
      }
    }
    return getGetUserMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListUsersRequest,
      com.udb.core.authn.services.v1.ListUsersResponse> getListUsersMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListUsers",
      requestType = com.udb.core.authn.services.v1.ListUsersRequest.class,
      responseType = com.udb.core.authn.services.v1.ListUsersResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListUsersRequest,
      com.udb.core.authn.services.v1.ListUsersResponse> getListUsersMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListUsersRequest, com.udb.core.authn.services.v1.ListUsersResponse> getListUsersMethod;
    if ((getListUsersMethod = AuthnServiceGrpc.getListUsersMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListUsersMethod = AuthnServiceGrpc.getListUsersMethod) == null) {
          AuthnServiceGrpc.getListUsersMethod = getListUsersMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListUsersRequest, com.udb.core.authn.services.v1.ListUsersResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListUsers"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListUsersRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListUsersResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListUsers"))
              .build();
        }
      }
    }
    return getListUsersMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.UpdateUserRequest,
      com.udb.core.authn.services.v1.UpdateUserResponse> getUpdateUserMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "UpdateUser",
      requestType = com.udb.core.authn.services.v1.UpdateUserRequest.class,
      responseType = com.udb.core.authn.services.v1.UpdateUserResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.UpdateUserRequest,
      com.udb.core.authn.services.v1.UpdateUserResponse> getUpdateUserMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.UpdateUserRequest, com.udb.core.authn.services.v1.UpdateUserResponse> getUpdateUserMethod;
    if ((getUpdateUserMethod = AuthnServiceGrpc.getUpdateUserMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getUpdateUserMethod = AuthnServiceGrpc.getUpdateUserMethod) == null) {
          AuthnServiceGrpc.getUpdateUserMethod = getUpdateUserMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.UpdateUserRequest, com.udb.core.authn.services.v1.UpdateUserResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "UpdateUser"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.UpdateUserRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.UpdateUserResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("UpdateUser"))
              .build();
        }
      }
    }
    return getUpdateUserMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ChangeUserStatusRequest,
      com.udb.core.authn.services.v1.ChangeUserStatusResponse> getChangeUserStatusMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ChangeUserStatus",
      requestType = com.udb.core.authn.services.v1.ChangeUserStatusRequest.class,
      responseType = com.udb.core.authn.services.v1.ChangeUserStatusResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ChangeUserStatusRequest,
      com.udb.core.authn.services.v1.ChangeUserStatusResponse> getChangeUserStatusMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ChangeUserStatusRequest, com.udb.core.authn.services.v1.ChangeUserStatusResponse> getChangeUserStatusMethod;
    if ((getChangeUserStatusMethod = AuthnServiceGrpc.getChangeUserStatusMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getChangeUserStatusMethod = AuthnServiceGrpc.getChangeUserStatusMethod) == null) {
          AuthnServiceGrpc.getChangeUserStatusMethod = getChangeUserStatusMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ChangeUserStatusRequest, com.udb.core.authn.services.v1.ChangeUserStatusResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ChangeUserStatus"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ChangeUserStatusRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ChangeUserStatusResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ChangeUserStatus"))
              .build();
        }
      }
    }
    return getChangeUserStatusMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EraseUserRequest,
      com.udb.core.authn.services.v1.EraseUserResponse> getEraseUserMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "EraseUser",
      requestType = com.udb.core.authn.services.v1.EraseUserRequest.class,
      responseType = com.udb.core.authn.services.v1.EraseUserResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EraseUserRequest,
      com.udb.core.authn.services.v1.EraseUserResponse> getEraseUserMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EraseUserRequest, com.udb.core.authn.services.v1.EraseUserResponse> getEraseUserMethod;
    if ((getEraseUserMethod = AuthnServiceGrpc.getEraseUserMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getEraseUserMethod = AuthnServiceGrpc.getEraseUserMethod) == null) {
          AuthnServiceGrpc.getEraseUserMethod = getEraseUserMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.EraseUserRequest, com.udb.core.authn.services.v1.EraseUserResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "EraseUser"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.EraseUserRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.EraseUserResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("EraseUser"))
              .build();
        }
      }
    }
    return getEraseUserMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetPasswordRequest,
      com.udb.core.authn.services.v1.AdminResetPasswordResponse> getAdminResetPasswordMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "AdminResetPassword",
      requestType = com.udb.core.authn.services.v1.AdminResetPasswordRequest.class,
      responseType = com.udb.core.authn.services.v1.AdminResetPasswordResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetPasswordRequest,
      com.udb.core.authn.services.v1.AdminResetPasswordResponse> getAdminResetPasswordMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetPasswordRequest, com.udb.core.authn.services.v1.AdminResetPasswordResponse> getAdminResetPasswordMethod;
    if ((getAdminResetPasswordMethod = AuthnServiceGrpc.getAdminResetPasswordMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAdminResetPasswordMethod = AuthnServiceGrpc.getAdminResetPasswordMethod) == null) {
          AuthnServiceGrpc.getAdminResetPasswordMethod = getAdminResetPasswordMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AdminResetPasswordRequest, com.udb.core.authn.services.v1.AdminResetPasswordResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "AdminResetPassword"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminResetPasswordRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminResetPasswordResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("AdminResetPassword"))
              .build();
        }
      }
    }
    return getAdminResetPasswordMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest,
      com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse> getSetServiceAccountPasswordMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "SetServiceAccountPassword",
      requestType = com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest.class,
      responseType = com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest,
      com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse> getSetServiceAccountPasswordMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest, com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse> getSetServiceAccountPasswordMethod;
    if ((getSetServiceAccountPasswordMethod = AuthnServiceGrpc.getSetServiceAccountPasswordMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getSetServiceAccountPasswordMethod = AuthnServiceGrpc.getSetServiceAccountPasswordMethod) == null) {
          AuthnServiceGrpc.getSetServiceAccountPasswordMethod = getSetServiceAccountPasswordMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest, com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "SetServiceAccountPassword"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("SetServiceAccountPassword"))
              .build();
        }
      }
    }
    return getSetServiceAccountPasswordMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest,
      com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse> getAdminSetTemporaryPasswordMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "AdminSetTemporaryPassword",
      requestType = com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest.class,
      responseType = com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest,
      com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse> getAdminSetTemporaryPasswordMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest, com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse> getAdminSetTemporaryPasswordMethod;
    if ((getAdminSetTemporaryPasswordMethod = AuthnServiceGrpc.getAdminSetTemporaryPasswordMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAdminSetTemporaryPasswordMethod = AuthnServiceGrpc.getAdminSetTemporaryPasswordMethod) == null) {
          AuthnServiceGrpc.getAdminSetTemporaryPasswordMethod = getAdminSetTemporaryPasswordMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest, com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "AdminSetTemporaryPassword"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("AdminSetTemporaryPassword"))
              .build();
        }
      }
    }
    return getAdminSetTemporaryPasswordMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest,
      com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse> getCompleteRequiredPasswordChangeMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "CompleteRequiredPasswordChange",
      requestType = com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest.class,
      responseType = com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest,
      com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse> getCompleteRequiredPasswordChangeMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest, com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse> getCompleteRequiredPasswordChangeMethod;
    if ((getCompleteRequiredPasswordChangeMethod = AuthnServiceGrpc.getCompleteRequiredPasswordChangeMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getCompleteRequiredPasswordChangeMethod = AuthnServiceGrpc.getCompleteRequiredPasswordChangeMethod) == null) {
          AuthnServiceGrpc.getCompleteRequiredPasswordChangeMethod = getCompleteRequiredPasswordChangeMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest, com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "CompleteRequiredPasswordChange"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("CompleteRequiredPasswordChange"))
              .build();
        }
      }
    }
    return getCompleteRequiredPasswordChangeMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendOTPRequest,
      com.udb.core.authn.services.v1.SendOTPResponse> getSendOTPMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "SendOTP",
      requestType = com.udb.core.authn.services.v1.SendOTPRequest.class,
      responseType = com.udb.core.authn.services.v1.SendOTPResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendOTPRequest,
      com.udb.core.authn.services.v1.SendOTPResponse> getSendOTPMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendOTPRequest, com.udb.core.authn.services.v1.SendOTPResponse> getSendOTPMethod;
    if ((getSendOTPMethod = AuthnServiceGrpc.getSendOTPMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getSendOTPMethod = AuthnServiceGrpc.getSendOTPMethod) == null) {
          AuthnServiceGrpc.getSendOTPMethod = getSendOTPMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.SendOTPRequest, com.udb.core.authn.services.v1.SendOTPResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "SendOTP"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SendOTPRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SendOTPResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("SendOTP"))
              .build();
        }
      }
    }
    return getSendOTPMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyOTPRequest,
      com.udb.core.authn.services.v1.VerifyOTPResponse> getVerifyOTPMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "VerifyOTP",
      requestType = com.udb.core.authn.services.v1.VerifyOTPRequest.class,
      responseType = com.udb.core.authn.services.v1.VerifyOTPResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyOTPRequest,
      com.udb.core.authn.services.v1.VerifyOTPResponse> getVerifyOTPMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyOTPRequest, com.udb.core.authn.services.v1.VerifyOTPResponse> getVerifyOTPMethod;
    if ((getVerifyOTPMethod = AuthnServiceGrpc.getVerifyOTPMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getVerifyOTPMethod = AuthnServiceGrpc.getVerifyOTPMethod) == null) {
          AuthnServiceGrpc.getVerifyOTPMethod = getVerifyOTPMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.VerifyOTPRequest, com.udb.core.authn.services.v1.VerifyOTPResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "VerifyOTP"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.VerifyOTPRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.VerifyOTPResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("VerifyOTP"))
              .build();
        }
      }
    }
    return getVerifyOTPMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResendOTPRequest,
      com.udb.core.authn.services.v1.ResendOTPResponse> getResendOTPMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ResendOTP",
      requestType = com.udb.core.authn.services.v1.ResendOTPRequest.class,
      responseType = com.udb.core.authn.services.v1.ResendOTPResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResendOTPRequest,
      com.udb.core.authn.services.v1.ResendOTPResponse> getResendOTPMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResendOTPRequest, com.udb.core.authn.services.v1.ResendOTPResponse> getResendOTPMethod;
    if ((getResendOTPMethod = AuthnServiceGrpc.getResendOTPMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getResendOTPMethod = AuthnServiceGrpc.getResendOTPMethod) == null) {
          AuthnServiceGrpc.getResendOTPMethod = getResendOTPMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ResendOTPRequest, com.udb.core.authn.services.v1.ResendOTPResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ResendOTP"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ResendOTPRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ResendOTPResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ResendOTP"))
              .build();
        }
      }
    }
    return getResendOTPMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AuthnRequest,
      com.udb.core.authn.services.v1.AuthnResponse> getAuthenticateMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "Authenticate",
      requestType = com.udb.core.authn.services.v1.AuthnRequest.class,
      responseType = com.udb.core.authn.services.v1.AuthnResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AuthnRequest,
      com.udb.core.authn.services.v1.AuthnResponse> getAuthenticateMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AuthnRequest, com.udb.core.authn.services.v1.AuthnResponse> getAuthenticateMethod;
    if ((getAuthenticateMethod = AuthnServiceGrpc.getAuthenticateMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAuthenticateMethod = AuthnServiceGrpc.getAuthenticateMethod) == null) {
          AuthnServiceGrpc.getAuthenticateMethod = getAuthenticateMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AuthnRequest, com.udb.core.authn.services.v1.AuthnResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "Authenticate"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AuthnRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AuthnResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("Authenticate"))
              .build();
        }
      }
    }
    return getAuthenticateMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginRequest,
      com.udb.core.authn.services.v1.LoginResponse> getLoginMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "Login",
      requestType = com.udb.core.authn.services.v1.LoginRequest.class,
      responseType = com.udb.core.authn.services.v1.LoginResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginRequest,
      com.udb.core.authn.services.v1.LoginResponse> getLoginMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginRequest, com.udb.core.authn.services.v1.LoginResponse> getLoginMethod;
    if ((getLoginMethod = AuthnServiceGrpc.getLoginMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getLoginMethod = AuthnServiceGrpc.getLoginMethod) == null) {
          AuthnServiceGrpc.getLoginMethod = getLoginMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.LoginRequest, com.udb.core.authn.services.v1.LoginResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "Login"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.LoginRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.LoginResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("Login"))
              .build();
        }
      }
    }
    return getLoginMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RefreshTokenRequest,
      com.udb.core.authn.services.v1.RefreshTokenResponse> getRefreshTokenMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RefreshToken",
      requestType = com.udb.core.authn.services.v1.RefreshTokenRequest.class,
      responseType = com.udb.core.authn.services.v1.RefreshTokenResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RefreshTokenRequest,
      com.udb.core.authn.services.v1.RefreshTokenResponse> getRefreshTokenMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RefreshTokenRequest, com.udb.core.authn.services.v1.RefreshTokenResponse> getRefreshTokenMethod;
    if ((getRefreshTokenMethod = AuthnServiceGrpc.getRefreshTokenMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRefreshTokenMethod = AuthnServiceGrpc.getRefreshTokenMethod) == null) {
          AuthnServiceGrpc.getRefreshTokenMethod = getRefreshTokenMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RefreshTokenRequest, com.udb.core.authn.services.v1.RefreshTokenResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RefreshToken"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RefreshTokenRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RefreshTokenResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RefreshToken"))
              .build();
        }
      }
    }
    return getRefreshTokenMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LogoutRequest,
      com.udb.core.authn.services.v1.LogoutResponse> getLogoutMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "Logout",
      requestType = com.udb.core.authn.services.v1.LogoutRequest.class,
      responseType = com.udb.core.authn.services.v1.LogoutResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LogoutRequest,
      com.udb.core.authn.services.v1.LogoutResponse> getLogoutMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LogoutRequest, com.udb.core.authn.services.v1.LogoutResponse> getLogoutMethod;
    if ((getLogoutMethod = AuthnServiceGrpc.getLogoutMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getLogoutMethod = AuthnServiceGrpc.getLogoutMethod) == null) {
          AuthnServiceGrpc.getLogoutMethod = getLogoutMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.LogoutRequest, com.udb.core.authn.services.v1.LogoutResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "Logout"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.LogoutRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.LogoutResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("Logout"))
              .build();
        }
      }
    }
    return getLogoutMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ChangePasswordRequest,
      com.udb.core.authn.services.v1.ChangePasswordResponse> getChangePasswordMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ChangePassword",
      requestType = com.udb.core.authn.services.v1.ChangePasswordRequest.class,
      responseType = com.udb.core.authn.services.v1.ChangePasswordResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ChangePasswordRequest,
      com.udb.core.authn.services.v1.ChangePasswordResponse> getChangePasswordMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ChangePasswordRequest, com.udb.core.authn.services.v1.ChangePasswordResponse> getChangePasswordMethod;
    if ((getChangePasswordMethod = AuthnServiceGrpc.getChangePasswordMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getChangePasswordMethod = AuthnServiceGrpc.getChangePasswordMethod) == null) {
          AuthnServiceGrpc.getChangePasswordMethod = getChangePasswordMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ChangePasswordRequest, com.udb.core.authn.services.v1.ChangePasswordResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ChangePassword"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ChangePasswordRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ChangePasswordResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ChangePassword"))
              .build();
        }
      }
    }
    return getChangePasswordMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ValidateTokenRequest,
      com.udb.core.authn.services.v1.ValidateTokenResponse> getValidateTokenMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ValidateToken",
      requestType = com.udb.core.authn.services.v1.ValidateTokenRequest.class,
      responseType = com.udb.core.authn.services.v1.ValidateTokenResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ValidateTokenRequest,
      com.udb.core.authn.services.v1.ValidateTokenResponse> getValidateTokenMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ValidateTokenRequest, com.udb.core.authn.services.v1.ValidateTokenResponse> getValidateTokenMethod;
    if ((getValidateTokenMethod = AuthnServiceGrpc.getValidateTokenMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getValidateTokenMethod = AuthnServiceGrpc.getValidateTokenMethod) == null) {
          AuthnServiceGrpc.getValidateTokenMethod = getValidateTokenMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ValidateTokenRequest, com.udb.core.authn.services.v1.ValidateTokenResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ValidateToken"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ValidateTokenRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ValidateTokenResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ValidateToken"))
              .build();
        }
      }
    }
    return getValidateTokenMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SetQuickUnlockPinRequest,
      com.udb.core.authn.services.v1.SetQuickUnlockPinResponse> getSetQuickUnlockPinMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "SetQuickUnlockPin",
      requestType = com.udb.core.authn.services.v1.SetQuickUnlockPinRequest.class,
      responseType = com.udb.core.authn.services.v1.SetQuickUnlockPinResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SetQuickUnlockPinRequest,
      com.udb.core.authn.services.v1.SetQuickUnlockPinResponse> getSetQuickUnlockPinMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SetQuickUnlockPinRequest, com.udb.core.authn.services.v1.SetQuickUnlockPinResponse> getSetQuickUnlockPinMethod;
    if ((getSetQuickUnlockPinMethod = AuthnServiceGrpc.getSetQuickUnlockPinMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getSetQuickUnlockPinMethod = AuthnServiceGrpc.getSetQuickUnlockPinMethod) == null) {
          AuthnServiceGrpc.getSetQuickUnlockPinMethod = getSetQuickUnlockPinMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.SetQuickUnlockPinRequest, com.udb.core.authn.services.v1.SetQuickUnlockPinResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "SetQuickUnlockPin"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SetQuickUnlockPinRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SetQuickUnlockPinResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("SetQuickUnlockPin"))
              .build();
        }
      }
    }
    return getSetQuickUnlockPinMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest,
      com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse> getVerifyQuickUnlockPinMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "VerifyQuickUnlockPin",
      requestType = com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest.class,
      responseType = com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest,
      com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse> getVerifyQuickUnlockPinMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest, com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse> getVerifyQuickUnlockPinMethod;
    if ((getVerifyQuickUnlockPinMethod = AuthnServiceGrpc.getVerifyQuickUnlockPinMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getVerifyQuickUnlockPinMethod = AuthnServiceGrpc.getVerifyQuickUnlockPinMethod) == null) {
          AuthnServiceGrpc.getVerifyQuickUnlockPinMethod = getVerifyQuickUnlockPinMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest, com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "VerifyQuickUnlockPin"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("VerifyQuickUnlockPin"))
              .build();
        }
      }
    }
    return getVerifyQuickUnlockPinMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest,
      com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse> getRemoveQuickUnlockPinMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RemoveQuickUnlockPin",
      requestType = com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest.class,
      responseType = com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest,
      com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse> getRemoveQuickUnlockPinMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest, com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse> getRemoveQuickUnlockPinMethod;
    if ((getRemoveQuickUnlockPinMethod = AuthnServiceGrpc.getRemoveQuickUnlockPinMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRemoveQuickUnlockPinMethod = AuthnServiceGrpc.getRemoveQuickUnlockPinMethod) == null) {
          AuthnServiceGrpc.getRemoveQuickUnlockPinMethod = getRemoveQuickUnlockPinMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest, com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RemoveQuickUnlockPin"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RemoveQuickUnlockPin"))
              .build();
        }
      }
    }
    return getRemoveQuickUnlockPinMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest,
      com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse> getAdminResetQuickUnlockPinMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "AdminResetQuickUnlockPin",
      requestType = com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest.class,
      responseType = com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest,
      com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse> getAdminResetQuickUnlockPinMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest, com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse> getAdminResetQuickUnlockPinMethod;
    if ((getAdminResetQuickUnlockPinMethod = AuthnServiceGrpc.getAdminResetQuickUnlockPinMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAdminResetQuickUnlockPinMethod = AuthnServiceGrpc.getAdminResetQuickUnlockPinMethod) == null) {
          AuthnServiceGrpc.getAdminResetQuickUnlockPinMethod = getAdminResetQuickUnlockPinMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest, com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "AdminResetQuickUnlockPin"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("AdminResetQuickUnlockPin"))
              .build();
        }
      }
    }
    return getAdminResetQuickUnlockPinMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest,
      com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse> getGetQuickUnlockPinStatusMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetQuickUnlockPinStatus",
      requestType = com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest.class,
      responseType = com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest,
      com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse> getGetQuickUnlockPinStatusMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest, com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse> getGetQuickUnlockPinStatusMethod;
    if ((getGetQuickUnlockPinStatusMethod = AuthnServiceGrpc.getGetQuickUnlockPinStatusMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetQuickUnlockPinStatusMethod = AuthnServiceGrpc.getGetQuickUnlockPinStatusMethod) == null) {
          AuthnServiceGrpc.getGetQuickUnlockPinStatusMethod = getGetQuickUnlockPinStatusMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest, com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetQuickUnlockPinStatus"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetQuickUnlockPinStatus"))
              .build();
        }
      }
    }
    return getGetQuickUnlockPinStatusMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateSessionRequest,
      com.udb.core.authn.services.v1.CreateSessionResponse> getCreateSessionMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "CreateSession",
      requestType = com.udb.core.authn.services.v1.CreateSessionRequest.class,
      responseType = com.udb.core.authn.services.v1.CreateSessionResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateSessionRequest,
      com.udb.core.authn.services.v1.CreateSessionResponse> getCreateSessionMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateSessionRequest, com.udb.core.authn.services.v1.CreateSessionResponse> getCreateSessionMethod;
    if ((getCreateSessionMethod = AuthnServiceGrpc.getCreateSessionMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getCreateSessionMethod = AuthnServiceGrpc.getCreateSessionMethod) == null) {
          AuthnServiceGrpc.getCreateSessionMethod = getCreateSessionMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.CreateSessionRequest, com.udb.core.authn.services.v1.CreateSessionResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "CreateSession"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateSessionRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateSessionResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("CreateSession"))
              .build();
        }
      }
    }
    return getCreateSessionMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RefreshSessionRequest,
      com.udb.core.authn.services.v1.RefreshSessionResponse> getRefreshSessionMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RefreshSession",
      requestType = com.udb.core.authn.services.v1.RefreshSessionRequest.class,
      responseType = com.udb.core.authn.services.v1.RefreshSessionResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RefreshSessionRequest,
      com.udb.core.authn.services.v1.RefreshSessionResponse> getRefreshSessionMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RefreshSessionRequest, com.udb.core.authn.services.v1.RefreshSessionResponse> getRefreshSessionMethod;
    if ((getRefreshSessionMethod = AuthnServiceGrpc.getRefreshSessionMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRefreshSessionMethod = AuthnServiceGrpc.getRefreshSessionMethod) == null) {
          AuthnServiceGrpc.getRefreshSessionMethod = getRefreshSessionMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RefreshSessionRequest, com.udb.core.authn.services.v1.RefreshSessionResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RefreshSession"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RefreshSessionRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RefreshSessionResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RefreshSession"))
              .build();
        }
      }
    }
    return getRefreshSessionMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetSessionRequest,
      com.udb.core.authn.services.v1.GetSessionResponse> getGetSessionMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetSession",
      requestType = com.udb.core.authn.services.v1.GetSessionRequest.class,
      responseType = com.udb.core.authn.services.v1.GetSessionResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetSessionRequest,
      com.udb.core.authn.services.v1.GetSessionResponse> getGetSessionMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetSessionRequest, com.udb.core.authn.services.v1.GetSessionResponse> getGetSessionMethod;
    if ((getGetSessionMethod = AuthnServiceGrpc.getGetSessionMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetSessionMethod = AuthnServiceGrpc.getGetSessionMethod) == null) {
          AuthnServiceGrpc.getGetSessionMethod = getGetSessionMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetSessionRequest, com.udb.core.authn.services.v1.GetSessionResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetSession"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetSessionRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetSessionResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetSession"))
              .build();
        }
      }
    }
    return getGetSessionMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListSessionsRequest,
      com.udb.core.authn.services.v1.ListSessionsResponse> getListSessionsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListSessions",
      requestType = com.udb.core.authn.services.v1.ListSessionsRequest.class,
      responseType = com.udb.core.authn.services.v1.ListSessionsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListSessionsRequest,
      com.udb.core.authn.services.v1.ListSessionsResponse> getListSessionsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListSessionsRequest, com.udb.core.authn.services.v1.ListSessionsResponse> getListSessionsMethod;
    if ((getListSessionsMethod = AuthnServiceGrpc.getListSessionsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListSessionsMethod = AuthnServiceGrpc.getListSessionsMethod) == null) {
          AuthnServiceGrpc.getListSessionsMethod = getListSessionsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListSessionsRequest, com.udb.core.authn.services.v1.ListSessionsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListSessions"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListSessionsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListSessionsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListSessions"))
              .build();
        }
      }
    }
    return getListSessionsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeSessionRequest,
      com.udb.core.authn.services.v1.RevokeSessionResponse> getRevokeSessionMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RevokeSession",
      requestType = com.udb.core.authn.services.v1.RevokeSessionRequest.class,
      responseType = com.udb.core.authn.services.v1.RevokeSessionResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeSessionRequest,
      com.udb.core.authn.services.v1.RevokeSessionResponse> getRevokeSessionMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeSessionRequest, com.udb.core.authn.services.v1.RevokeSessionResponse> getRevokeSessionMethod;
    if ((getRevokeSessionMethod = AuthnServiceGrpc.getRevokeSessionMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRevokeSessionMethod = AuthnServiceGrpc.getRevokeSessionMethod) == null) {
          AuthnServiceGrpc.getRevokeSessionMethod = getRevokeSessionMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RevokeSessionRequest, com.udb.core.authn.services.v1.RevokeSessionResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RevokeSession"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeSessionRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeSessionResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RevokeSession"))
              .build();
        }
      }
    }
    return getRevokeSessionMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ValidateCSRFRequest,
      com.udb.core.authn.services.v1.ValidateCSRFResponse> getValidateCSRFMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ValidateCSRF",
      requestType = com.udb.core.authn.services.v1.ValidateCSRFRequest.class,
      responseType = com.udb.core.authn.services.v1.ValidateCSRFResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ValidateCSRFRequest,
      com.udb.core.authn.services.v1.ValidateCSRFResponse> getValidateCSRFMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ValidateCSRFRequest, com.udb.core.authn.services.v1.ValidateCSRFResponse> getValidateCSRFMethod;
    if ((getValidateCSRFMethod = AuthnServiceGrpc.getValidateCSRFMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getValidateCSRFMethod = AuthnServiceGrpc.getValidateCSRFMethod) == null) {
          AuthnServiceGrpc.getValidateCSRFMethod = getValidateCSRFMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ValidateCSRFRequest, com.udb.core.authn.services.v1.ValidateCSRFResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ValidateCSRF"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ValidateCSRFRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ValidateCSRFResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ValidateCSRF"))
              .build();
        }
      }
    }
    return getValidateCSRFMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EnrollMFARequest,
      com.udb.core.authn.services.v1.EnrollMFAResponse> getEnrollMFAMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "EnrollMFA",
      requestType = com.udb.core.authn.services.v1.EnrollMFARequest.class,
      responseType = com.udb.core.authn.services.v1.EnrollMFAResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EnrollMFARequest,
      com.udb.core.authn.services.v1.EnrollMFAResponse> getEnrollMFAMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EnrollMFARequest, com.udb.core.authn.services.v1.EnrollMFAResponse> getEnrollMFAMethod;
    if ((getEnrollMFAMethod = AuthnServiceGrpc.getEnrollMFAMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getEnrollMFAMethod = AuthnServiceGrpc.getEnrollMFAMethod) == null) {
          AuthnServiceGrpc.getEnrollMFAMethod = getEnrollMFAMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.EnrollMFARequest, com.udb.core.authn.services.v1.EnrollMFAResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "EnrollMFA"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.EnrollMFARequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.EnrollMFAResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("EnrollMFA"))
              .build();
        }
      }
    }
    return getEnrollMFAMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest,
      com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse> getConfirmMFAEnrollmentMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ConfirmMFAEnrollment",
      requestType = com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest.class,
      responseType = com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest,
      com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse> getConfirmMFAEnrollmentMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest, com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse> getConfirmMFAEnrollmentMethod;
    if ((getConfirmMFAEnrollmentMethod = AuthnServiceGrpc.getConfirmMFAEnrollmentMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getConfirmMFAEnrollmentMethod = AuthnServiceGrpc.getConfirmMFAEnrollmentMethod) == null) {
          AuthnServiceGrpc.getConfirmMFAEnrollmentMethod = getConfirmMFAEnrollmentMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest, com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ConfirmMFAEnrollment"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ConfirmMFAEnrollment"))
              .build();
        }
      }
    }
    return getConfirmMFAEnrollmentMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest,
      com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse> getGenerateRecoveryCodesMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GenerateRecoveryCodes",
      requestType = com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest.class,
      responseType = com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest,
      com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse> getGenerateRecoveryCodesMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest, com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse> getGenerateRecoveryCodesMethod;
    if ((getGenerateRecoveryCodesMethod = AuthnServiceGrpc.getGenerateRecoveryCodesMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGenerateRecoveryCodesMethod = AuthnServiceGrpc.getGenerateRecoveryCodesMethod) == null) {
          AuthnServiceGrpc.getGenerateRecoveryCodesMethod = getGenerateRecoveryCodesMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest, com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GenerateRecoveryCodes"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GenerateRecoveryCodes"))
              .build();
        }
      }
    }
    return getGenerateRecoveryCodesMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PutMfaPolicyRequest,
      com.udb.core.authn.services.v1.PutMfaPolicyResponse> getPutMfaPolicyMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "PutMfaPolicy",
      requestType = com.udb.core.authn.services.v1.PutMfaPolicyRequest.class,
      responseType = com.udb.core.authn.services.v1.PutMfaPolicyResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PutMfaPolicyRequest,
      com.udb.core.authn.services.v1.PutMfaPolicyResponse> getPutMfaPolicyMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PutMfaPolicyRequest, com.udb.core.authn.services.v1.PutMfaPolicyResponse> getPutMfaPolicyMethod;
    if ((getPutMfaPolicyMethod = AuthnServiceGrpc.getPutMfaPolicyMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getPutMfaPolicyMethod = AuthnServiceGrpc.getPutMfaPolicyMethod) == null) {
          AuthnServiceGrpc.getPutMfaPolicyMethod = getPutMfaPolicyMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.PutMfaPolicyRequest, com.udb.core.authn.services.v1.PutMfaPolicyResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "PutMfaPolicy"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.PutMfaPolicyRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.PutMfaPolicyResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("PutMfaPolicy"))
              .build();
        }
      }
    }
    return getPutMfaPolicyMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetMfaPolicyRequest,
      com.udb.core.authn.services.v1.GetMfaPolicyResponse> getGetMfaPolicyMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetMfaPolicy",
      requestType = com.udb.core.authn.services.v1.GetMfaPolicyRequest.class,
      responseType = com.udb.core.authn.services.v1.GetMfaPolicyResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetMfaPolicyRequest,
      com.udb.core.authn.services.v1.GetMfaPolicyResponse> getGetMfaPolicyMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetMfaPolicyRequest, com.udb.core.authn.services.v1.GetMfaPolicyResponse> getGetMfaPolicyMethod;
    if ((getGetMfaPolicyMethod = AuthnServiceGrpc.getGetMfaPolicyMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetMfaPolicyMethod = AuthnServiceGrpc.getGetMfaPolicyMethod) == null) {
          AuthnServiceGrpc.getGetMfaPolicyMethod = getGetMfaPolicyMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetMfaPolicyRequest, com.udb.core.authn.services.v1.GetMfaPolicyResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetMfaPolicy"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetMfaPolicyRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetMfaPolicyResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetMfaPolicy"))
              .build();
        }
      }
    }
    return getGetMfaPolicyMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ForgotPasswordRequest,
      com.udb.core.authn.services.v1.ForgotPasswordResponse> getForgotPasswordMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ForgotPassword",
      requestType = com.udb.core.authn.services.v1.ForgotPasswordRequest.class,
      responseType = com.udb.core.authn.services.v1.ForgotPasswordResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ForgotPasswordRequest,
      com.udb.core.authn.services.v1.ForgotPasswordResponse> getForgotPasswordMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ForgotPasswordRequest, com.udb.core.authn.services.v1.ForgotPasswordResponse> getForgotPasswordMethod;
    if ((getForgotPasswordMethod = AuthnServiceGrpc.getForgotPasswordMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getForgotPasswordMethod = AuthnServiceGrpc.getForgotPasswordMethod) == null) {
          AuthnServiceGrpc.getForgotPasswordMethod = getForgotPasswordMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ForgotPasswordRequest, com.udb.core.authn.services.v1.ForgotPasswordResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ForgotPassword"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ForgotPasswordRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ForgotPasswordResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ForgotPassword"))
              .build();
        }
      }
    }
    return getForgotPasswordMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResetPasswordRequest,
      com.udb.core.authn.services.v1.ResetPasswordResponse> getResetPasswordMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ResetPassword",
      requestType = com.udb.core.authn.services.v1.ResetPasswordRequest.class,
      responseType = com.udb.core.authn.services.v1.ResetPasswordResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResetPasswordRequest,
      com.udb.core.authn.services.v1.ResetPasswordResponse> getResetPasswordMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResetPasswordRequest, com.udb.core.authn.services.v1.ResetPasswordResponse> getResetPasswordMethod;
    if ((getResetPasswordMethod = AuthnServiceGrpc.getResetPasswordMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getResetPasswordMethod = AuthnServiceGrpc.getResetPasswordMethod) == null) {
          AuthnServiceGrpc.getResetPasswordMethod = getResetPasswordMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ResetPasswordRequest, com.udb.core.authn.services.v1.ResetPasswordResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ResetPassword"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ResetPasswordRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ResetPasswordResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ResetPassword"))
              .build();
        }
      }
    }
    return getResetPasswordMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.IntrospectTokenRequest,
      com.udb.core.authn.services.v1.IntrospectTokenResponse> getIntrospectTokenMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "IntrospectToken",
      requestType = com.udb.core.authn.services.v1.IntrospectTokenRequest.class,
      responseType = com.udb.core.authn.services.v1.IntrospectTokenResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.IntrospectTokenRequest,
      com.udb.core.authn.services.v1.IntrospectTokenResponse> getIntrospectTokenMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.IntrospectTokenRequest, com.udb.core.authn.services.v1.IntrospectTokenResponse> getIntrospectTokenMethod;
    if ((getIntrospectTokenMethod = AuthnServiceGrpc.getIntrospectTokenMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getIntrospectTokenMethod = AuthnServiceGrpc.getIntrospectTokenMethod) == null) {
          AuthnServiceGrpc.getIntrospectTokenMethod = getIntrospectTokenMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.IntrospectTokenRequest, com.udb.core.authn.services.v1.IntrospectTokenResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "IntrospectToken"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.IntrospectTokenRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.IntrospectTokenResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("IntrospectToken"))
              .build();
        }
      }
    }
    return getIntrospectTokenMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendPhoneVerificationRequest,
      com.udb.core.authn.services.v1.SendPhoneVerificationResponse> getSendPhoneVerificationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "SendPhoneVerification",
      requestType = com.udb.core.authn.services.v1.SendPhoneVerificationRequest.class,
      responseType = com.udb.core.authn.services.v1.SendPhoneVerificationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendPhoneVerificationRequest,
      com.udb.core.authn.services.v1.SendPhoneVerificationResponse> getSendPhoneVerificationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendPhoneVerificationRequest, com.udb.core.authn.services.v1.SendPhoneVerificationResponse> getSendPhoneVerificationMethod;
    if ((getSendPhoneVerificationMethod = AuthnServiceGrpc.getSendPhoneVerificationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getSendPhoneVerificationMethod = AuthnServiceGrpc.getSendPhoneVerificationMethod) == null) {
          AuthnServiceGrpc.getSendPhoneVerificationMethod = getSendPhoneVerificationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.SendPhoneVerificationRequest, com.udb.core.authn.services.v1.SendPhoneVerificationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "SendPhoneVerification"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SendPhoneVerificationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SendPhoneVerificationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("SendPhoneVerification"))
              .build();
        }
      }
    }
    return getSendPhoneVerificationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetJwksRequest,
      com.udb.core.authn.services.v1.GetJwksResponse> getGetJwksMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetJwks",
      requestType = com.udb.core.authn.services.v1.GetJwksRequest.class,
      responseType = com.udb.core.authn.services.v1.GetJwksResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetJwksRequest,
      com.udb.core.authn.services.v1.GetJwksResponse> getGetJwksMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetJwksRequest, com.udb.core.authn.services.v1.GetJwksResponse> getGetJwksMethod;
    if ((getGetJwksMethod = AuthnServiceGrpc.getGetJwksMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetJwksMethod = AuthnServiceGrpc.getGetJwksMethod) == null) {
          AuthnServiceGrpc.getGetJwksMethod = getGetJwksMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetJwksRequest, com.udb.core.authn.services.v1.GetJwksResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetJwks"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetJwksRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetJwksResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetJwks"))
              .build();
        }
      }
    }
    return getGetJwksMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest,
      com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse> getStartWebAuthnRegistrationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "StartWebAuthnRegistration",
      requestType = com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest.class,
      responseType = com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest,
      com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse> getStartWebAuthnRegistrationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest, com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse> getStartWebAuthnRegistrationMethod;
    if ((getStartWebAuthnRegistrationMethod = AuthnServiceGrpc.getStartWebAuthnRegistrationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getStartWebAuthnRegistrationMethod = AuthnServiceGrpc.getStartWebAuthnRegistrationMethod) == null) {
          AuthnServiceGrpc.getStartWebAuthnRegistrationMethod = getStartWebAuthnRegistrationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest, com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "StartWebAuthnRegistration"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("StartWebAuthnRegistration"))
              .build();
        }
      }
    }
    return getStartWebAuthnRegistrationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest,
      com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse> getFinishWebAuthnRegistrationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "FinishWebAuthnRegistration",
      requestType = com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest.class,
      responseType = com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest,
      com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse> getFinishWebAuthnRegistrationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest, com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse> getFinishWebAuthnRegistrationMethod;
    if ((getFinishWebAuthnRegistrationMethod = AuthnServiceGrpc.getFinishWebAuthnRegistrationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getFinishWebAuthnRegistrationMethod = AuthnServiceGrpc.getFinishWebAuthnRegistrationMethod) == null) {
          AuthnServiceGrpc.getFinishWebAuthnRegistrationMethod = getFinishWebAuthnRegistrationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest, com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "FinishWebAuthnRegistration"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("FinishWebAuthnRegistration"))
              .build();
        }
      }
    }
    return getFinishWebAuthnRegistrationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest,
      com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse> getStartWebAuthnAuthenticationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "StartWebAuthnAuthentication",
      requestType = com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest.class,
      responseType = com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest,
      com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse> getStartWebAuthnAuthenticationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest, com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse> getStartWebAuthnAuthenticationMethod;
    if ((getStartWebAuthnAuthenticationMethod = AuthnServiceGrpc.getStartWebAuthnAuthenticationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getStartWebAuthnAuthenticationMethod = AuthnServiceGrpc.getStartWebAuthnAuthenticationMethod) == null) {
          AuthnServiceGrpc.getStartWebAuthnAuthenticationMethod = getStartWebAuthnAuthenticationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest, com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "StartWebAuthnAuthentication"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("StartWebAuthnAuthentication"))
              .build();
        }
      }
    }
    return getStartWebAuthnAuthenticationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest,
      com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse> getFinishWebAuthnAuthenticationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "FinishWebAuthnAuthentication",
      requestType = com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest.class,
      responseType = com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest,
      com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse> getFinishWebAuthnAuthenticationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest, com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse> getFinishWebAuthnAuthenticationMethod;
    if ((getFinishWebAuthnAuthenticationMethod = AuthnServiceGrpc.getFinishWebAuthnAuthenticationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getFinishWebAuthnAuthenticationMethod = AuthnServiceGrpc.getFinishWebAuthnAuthenticationMethod) == null) {
          AuthnServiceGrpc.getFinishWebAuthnAuthenticationMethod = getFinishWebAuthnAuthenticationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest, com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "FinishWebAuthnAuthentication"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("FinishWebAuthnAuthentication"))
              .build();
        }
      }
    }
    return getFinishWebAuthnAuthenticationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListDevicesRequest,
      com.udb.core.authn.services.v1.ListDevicesResponse> getListDevicesMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListDevices",
      requestType = com.udb.core.authn.services.v1.ListDevicesRequest.class,
      responseType = com.udb.core.authn.services.v1.ListDevicesResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListDevicesRequest,
      com.udb.core.authn.services.v1.ListDevicesResponse> getListDevicesMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListDevicesRequest, com.udb.core.authn.services.v1.ListDevicesResponse> getListDevicesMethod;
    if ((getListDevicesMethod = AuthnServiceGrpc.getListDevicesMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListDevicesMethod = AuthnServiceGrpc.getListDevicesMethod) == null) {
          AuthnServiceGrpc.getListDevicesMethod = getListDevicesMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListDevicesRequest, com.udb.core.authn.services.v1.ListDevicesResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListDevices"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListDevicesRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListDevicesResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListDevices"))
              .build();
        }
      }
    }
    return getListDevicesMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeDeviceRequest,
      com.udb.core.authn.services.v1.RevokeDeviceResponse> getRevokeDeviceMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RevokeDevice",
      requestType = com.udb.core.authn.services.v1.RevokeDeviceRequest.class,
      responseType = com.udb.core.authn.services.v1.RevokeDeviceResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeDeviceRequest,
      com.udb.core.authn.services.v1.RevokeDeviceResponse> getRevokeDeviceMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeDeviceRequest, com.udb.core.authn.services.v1.RevokeDeviceResponse> getRevokeDeviceMethod;
    if ((getRevokeDeviceMethod = AuthnServiceGrpc.getRevokeDeviceMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRevokeDeviceMethod = AuthnServiceGrpc.getRevokeDeviceMethod) == null) {
          AuthnServiceGrpc.getRevokeDeviceMethod = getRevokeDeviceMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RevokeDeviceRequest, com.udb.core.authn.services.v1.RevokeDeviceResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RevokeDevice"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeDeviceRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeDeviceResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RevokeDevice"))
              .build();
        }
      }
    }
    return getRevokeDeviceMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeSessionRequest,
      com.udb.core.authn.services.v1.AdminRevokeSessionResponse> getAdminRevokeSessionMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "AdminRevokeSession",
      requestType = com.udb.core.authn.services.v1.AdminRevokeSessionRequest.class,
      responseType = com.udb.core.authn.services.v1.AdminRevokeSessionResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeSessionRequest,
      com.udb.core.authn.services.v1.AdminRevokeSessionResponse> getAdminRevokeSessionMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeSessionRequest, com.udb.core.authn.services.v1.AdminRevokeSessionResponse> getAdminRevokeSessionMethod;
    if ((getAdminRevokeSessionMethod = AuthnServiceGrpc.getAdminRevokeSessionMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAdminRevokeSessionMethod = AuthnServiceGrpc.getAdminRevokeSessionMethod) == null) {
          AuthnServiceGrpc.getAdminRevokeSessionMethod = getAdminRevokeSessionMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AdminRevokeSessionRequest, com.udb.core.authn.services.v1.AdminRevokeSessionResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "AdminRevokeSession"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminRevokeSessionRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminRevokeSessionResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("AdminRevokeSession"))
              .build();
        }
      }
    }
    return getAdminRevokeSessionMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest,
      com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse> getAdminRevokeAllUserSessionsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "AdminRevokeAllUserSessions",
      requestType = com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest.class,
      responseType = com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest,
      com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse> getAdminRevokeAllUserSessionsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest, com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse> getAdminRevokeAllUserSessionsMethod;
    if ((getAdminRevokeAllUserSessionsMethod = AuthnServiceGrpc.getAdminRevokeAllUserSessionsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAdminRevokeAllUserSessionsMethod = AuthnServiceGrpc.getAdminRevokeAllUserSessionsMethod) == null) {
          AuthnServiceGrpc.getAdminRevokeAllUserSessionsMethod = getAdminRevokeAllUserSessionsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest, com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "AdminRevokeAllUserSessions"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("AdminRevokeAllUserSessions"))
              .build();
        }
      }
    }
    return getAdminRevokeAllUserSessionsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest,
      com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse> getAdminRevokeAllTenantSessionsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "AdminRevokeAllTenantSessions",
      requestType = com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest.class,
      responseType = com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest,
      com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse> getAdminRevokeAllTenantSessionsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest, com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse> getAdminRevokeAllTenantSessionsMethod;
    if ((getAdminRevokeAllTenantSessionsMethod = AuthnServiceGrpc.getAdminRevokeAllTenantSessionsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAdminRevokeAllTenantSessionsMethod = AuthnServiceGrpc.getAdminRevokeAllTenantSessionsMethod) == null) {
          AuthnServiceGrpc.getAdminRevokeAllTenantSessionsMethod = getAdminRevokeAllTenantSessionsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest, com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "AdminRevokeAllTenantSessions"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("AdminRevokeAllTenantSessions"))
              .build();
        }
      }
    }
    return getAdminRevokeAllTenantSessionsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EmergencyRevokeRequest,
      com.udb.core.authn.services.v1.EmergencyRevokeResponse> getEmergencyRevokeMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "EmergencyRevoke",
      requestType = com.udb.core.authn.services.v1.EmergencyRevokeRequest.class,
      responseType = com.udb.core.authn.services.v1.EmergencyRevokeResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EmergencyRevokeRequest,
      com.udb.core.authn.services.v1.EmergencyRevokeResponse> getEmergencyRevokeMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.EmergencyRevokeRequest, com.udb.core.authn.services.v1.EmergencyRevokeResponse> getEmergencyRevokeMethod;
    if ((getEmergencyRevokeMethod = AuthnServiceGrpc.getEmergencyRevokeMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getEmergencyRevokeMethod = AuthnServiceGrpc.getEmergencyRevokeMethod) == null) {
          AuthnServiceGrpc.getEmergencyRevokeMethod = getEmergencyRevokeMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.EmergencyRevokeRequest, com.udb.core.authn.services.v1.EmergencyRevokeResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "EmergencyRevoke"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.EmergencyRevokeRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.EmergencyRevokeResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("EmergencyRevoke"))
              .build();
        }
      }
    }
    return getEmergencyRevokeMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.IssueMfaChallengeRequest,
      com.udb.core.authn.services.v1.IssueMfaChallengeResponse> getIssueMfaChallengeMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "IssueMfaChallenge",
      requestType = com.udb.core.authn.services.v1.IssueMfaChallengeRequest.class,
      responseType = com.udb.core.authn.services.v1.IssueMfaChallengeResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.IssueMfaChallengeRequest,
      com.udb.core.authn.services.v1.IssueMfaChallengeResponse> getIssueMfaChallengeMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.IssueMfaChallengeRequest, com.udb.core.authn.services.v1.IssueMfaChallengeResponse> getIssueMfaChallengeMethod;
    if ((getIssueMfaChallengeMethod = AuthnServiceGrpc.getIssueMfaChallengeMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getIssueMfaChallengeMethod = AuthnServiceGrpc.getIssueMfaChallengeMethod) == null) {
          AuthnServiceGrpc.getIssueMfaChallengeMethod = getIssueMfaChallengeMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.IssueMfaChallengeRequest, com.udb.core.authn.services.v1.IssueMfaChallengeResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "IssueMfaChallenge"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.IssueMfaChallengeRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.IssueMfaChallengeResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("IssueMfaChallenge"))
              .build();
        }
      }
    }
    return getIssueMfaChallengeMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyMfaChallengeRequest,
      com.udb.core.authn.services.v1.VerifyMfaChallengeResponse> getVerifyMfaChallengeMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "VerifyMfaChallenge",
      requestType = com.udb.core.authn.services.v1.VerifyMfaChallengeRequest.class,
      responseType = com.udb.core.authn.services.v1.VerifyMfaChallengeResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyMfaChallengeRequest,
      com.udb.core.authn.services.v1.VerifyMfaChallengeResponse> getVerifyMfaChallengeMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.VerifyMfaChallengeRequest, com.udb.core.authn.services.v1.VerifyMfaChallengeResponse> getVerifyMfaChallengeMethod;
    if ((getVerifyMfaChallengeMethod = AuthnServiceGrpc.getVerifyMfaChallengeMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getVerifyMfaChallengeMethod = AuthnServiceGrpc.getVerifyMfaChallengeMethod) == null) {
          AuthnServiceGrpc.getVerifyMfaChallengeMethod = getVerifyMfaChallengeMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.VerifyMfaChallengeRequest, com.udb.core.authn.services.v1.VerifyMfaChallengeResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "VerifyMfaChallenge"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.VerifyMfaChallengeRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.VerifyMfaChallengeResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("VerifyMfaChallenge"))
              .build();
        }
      }
    }
    return getVerifyMfaChallengeMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListMfaFactorsRequest,
      com.udb.core.authn.services.v1.ListMfaFactorsResponse> getListMfaFactorsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListMfaFactors",
      requestType = com.udb.core.authn.services.v1.ListMfaFactorsRequest.class,
      responseType = com.udb.core.authn.services.v1.ListMfaFactorsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListMfaFactorsRequest,
      com.udb.core.authn.services.v1.ListMfaFactorsResponse> getListMfaFactorsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListMfaFactorsRequest, com.udb.core.authn.services.v1.ListMfaFactorsResponse> getListMfaFactorsMethod;
    if ((getListMfaFactorsMethod = AuthnServiceGrpc.getListMfaFactorsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListMfaFactorsMethod = AuthnServiceGrpc.getListMfaFactorsMethod) == null) {
          AuthnServiceGrpc.getListMfaFactorsMethod = getListMfaFactorsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListMfaFactorsRequest, com.udb.core.authn.services.v1.ListMfaFactorsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListMfaFactors"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListMfaFactorsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListMfaFactorsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListMfaFactors"))
              .build();
        }
      }
    }
    return getListMfaFactorsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DisableMfaFactorRequest,
      com.udb.core.authn.services.v1.DisableMfaFactorResponse> getDisableMfaFactorMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "DisableMfaFactor",
      requestType = com.udb.core.authn.services.v1.DisableMfaFactorRequest.class,
      responseType = com.udb.core.authn.services.v1.DisableMfaFactorResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DisableMfaFactorRequest,
      com.udb.core.authn.services.v1.DisableMfaFactorResponse> getDisableMfaFactorMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DisableMfaFactorRequest, com.udb.core.authn.services.v1.DisableMfaFactorResponse> getDisableMfaFactorMethod;
    if ((getDisableMfaFactorMethod = AuthnServiceGrpc.getDisableMfaFactorMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getDisableMfaFactorMethod = AuthnServiceGrpc.getDisableMfaFactorMethod) == null) {
          AuthnServiceGrpc.getDisableMfaFactorMethod = getDisableMfaFactorMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.DisableMfaFactorRequest, com.udb.core.authn.services.v1.DisableMfaFactorResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "DisableMfaFactor"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.DisableMfaFactorRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.DisableMfaFactorResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("DisableMfaFactor"))
              .build();
        }
      }
    }
    return getDisableMfaFactorMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RenamePasskeyRequest,
      com.udb.core.authn.services.v1.RenamePasskeyResponse> getRenamePasskeyMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RenamePasskey",
      requestType = com.udb.core.authn.services.v1.RenamePasskeyRequest.class,
      responseType = com.udb.core.authn.services.v1.RenamePasskeyResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RenamePasskeyRequest,
      com.udb.core.authn.services.v1.RenamePasskeyResponse> getRenamePasskeyMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RenamePasskeyRequest, com.udb.core.authn.services.v1.RenamePasskeyResponse> getRenamePasskeyMethod;
    if ((getRenamePasskeyMethod = AuthnServiceGrpc.getRenamePasskeyMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRenamePasskeyMethod = AuthnServiceGrpc.getRenamePasskeyMethod) == null) {
          AuthnServiceGrpc.getRenamePasskeyMethod = getRenamePasskeyMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RenamePasskeyRequest, com.udb.core.authn.services.v1.RenamePasskeyResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RenamePasskey"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RenamePasskeyRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RenamePasskeyResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RenamePasskey"))
              .build();
        }
      }
    }
    return getRenamePasskeyMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest,
      com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse> getRevokeRecoveryCodesMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RevokeRecoveryCodes",
      requestType = com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest.class,
      responseType = com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest,
      com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse> getRevokeRecoveryCodesMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest, com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse> getRevokeRecoveryCodesMethod;
    if ((getRevokeRecoveryCodesMethod = AuthnServiceGrpc.getRevokeRecoveryCodesMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRevokeRecoveryCodesMethod = AuthnServiceGrpc.getRevokeRecoveryCodesMethod) == null) {
          AuthnServiceGrpc.getRevokeRecoveryCodesMethod = getRevokeRecoveryCodesMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest, com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RevokeRecoveryCodes"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RevokeRecoveryCodes"))
              .build();
        }
      }
    }
    return getRevokeRecoveryCodesMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetMfaRequest,
      com.udb.core.authn.services.v1.AdminResetMfaResponse> getAdminResetMfaMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "AdminResetMfa",
      requestType = com.udb.core.authn.services.v1.AdminResetMfaRequest.class,
      responseType = com.udb.core.authn.services.v1.AdminResetMfaResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetMfaRequest,
      com.udb.core.authn.services.v1.AdminResetMfaResponse> getAdminResetMfaMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AdminResetMfaRequest, com.udb.core.authn.services.v1.AdminResetMfaResponse> getAdminResetMfaMethod;
    if ((getAdminResetMfaMethod = AuthnServiceGrpc.getAdminResetMfaMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAdminResetMfaMethod = AuthnServiceGrpc.getAdminResetMfaMethod) == null) {
          AuthnServiceGrpc.getAdminResetMfaMethod = getAdminResetMfaMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AdminResetMfaRequest, com.udb.core.authn.services.v1.AdminResetMfaResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "AdminResetMfa"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminResetMfaRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AdminResetMfaResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("AdminResetMfa"))
              .build();
        }
      }
    }
    return getAdminResetMfaMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest,
      com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse> getListWebAuthnCredentialsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListWebAuthnCredentials",
      requestType = com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest.class,
      responseType = com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest,
      com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse> getListWebAuthnCredentialsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest, com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse> getListWebAuthnCredentialsMethod;
    if ((getListWebAuthnCredentialsMethod = AuthnServiceGrpc.getListWebAuthnCredentialsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListWebAuthnCredentialsMethod = AuthnServiceGrpc.getListWebAuthnCredentialsMethod) == null) {
          AuthnServiceGrpc.getListWebAuthnCredentialsMethod = getListWebAuthnCredentialsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest, com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListWebAuthnCredentials"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListWebAuthnCredentials"))
              .build();
        }
      }
    }
    return getListWebAuthnCredentialsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest,
      com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse> getDeleteWebAuthnCredentialMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "DeleteWebAuthnCredential",
      requestType = com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest.class,
      responseType = com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest,
      com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse> getDeleteWebAuthnCredentialMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest, com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse> getDeleteWebAuthnCredentialMethod;
    if ((getDeleteWebAuthnCredentialMethod = AuthnServiceGrpc.getDeleteWebAuthnCredentialMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getDeleteWebAuthnCredentialMethod = AuthnServiceGrpc.getDeleteWebAuthnCredentialMethod) == null) {
          AuthnServiceGrpc.getDeleteWebAuthnCredentialMethod = getDeleteWebAuthnCredentialMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest, com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "DeleteWebAuthnCredential"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("DeleteWebAuthnCredential"))
              .build();
        }
      }
    }
    return getDeleteWebAuthnCredentialMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse> getCreateServiceAccountGrantMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "CreateServiceAccountGrant",
      requestType = com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest.class,
      responseType = com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse> getCreateServiceAccountGrantMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest, com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse> getCreateServiceAccountGrantMethod;
    if ((getCreateServiceAccountGrantMethod = AuthnServiceGrpc.getCreateServiceAccountGrantMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getCreateServiceAccountGrantMethod = AuthnServiceGrpc.getCreateServiceAccountGrantMethod) == null) {
          AuthnServiceGrpc.getCreateServiceAccountGrantMethod = getCreateServiceAccountGrantMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest, com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "CreateServiceAccountGrant"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("CreateServiceAccountGrant"))
              .build();
        }
      }
    }
    return getCreateServiceAccountGrantMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.GetServiceAccountGrantResponse> getGetServiceAccountGrantMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetServiceAccountGrant",
      requestType = com.udb.core.authn.services.v1.GetServiceAccountGrantRequest.class,
      responseType = com.udb.core.authn.services.v1.GetServiceAccountGrantResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.GetServiceAccountGrantResponse> getGetServiceAccountGrantMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetServiceAccountGrantRequest, com.udb.core.authn.services.v1.GetServiceAccountGrantResponse> getGetServiceAccountGrantMethod;
    if ((getGetServiceAccountGrantMethod = AuthnServiceGrpc.getGetServiceAccountGrantMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetServiceAccountGrantMethod = AuthnServiceGrpc.getGetServiceAccountGrantMethod) == null) {
          AuthnServiceGrpc.getGetServiceAccountGrantMethod = getGetServiceAccountGrantMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetServiceAccountGrantRequest, com.udb.core.authn.services.v1.GetServiceAccountGrantResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetServiceAccountGrant"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetServiceAccountGrantRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetServiceAccountGrantResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetServiceAccountGrant"))
              .build();
        }
      }
    }
    return getGetServiceAccountGrantMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest,
      com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse> getListServiceAccountGrantsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListServiceAccountGrants",
      requestType = com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest.class,
      responseType = com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest,
      com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse> getListServiceAccountGrantsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest, com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse> getListServiceAccountGrantsMethod;
    if ((getListServiceAccountGrantsMethod = AuthnServiceGrpc.getListServiceAccountGrantsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListServiceAccountGrantsMethod = AuthnServiceGrpc.getListServiceAccountGrantsMethod) == null) {
          AuthnServiceGrpc.getListServiceAccountGrantsMethod = getListServiceAccountGrantsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest, com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListServiceAccountGrants"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListServiceAccountGrants"))
              .build();
        }
      }
    }
    return getListServiceAccountGrantsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse> getReplaceServiceAccountGrantMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ReplaceServiceAccountGrant",
      requestType = com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest.class,
      responseType = com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse> getReplaceServiceAccountGrantMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest, com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse> getReplaceServiceAccountGrantMethod;
    if ((getReplaceServiceAccountGrantMethod = AuthnServiceGrpc.getReplaceServiceAccountGrantMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getReplaceServiceAccountGrantMethod = AuthnServiceGrpc.getReplaceServiceAccountGrantMethod) == null) {
          AuthnServiceGrpc.getReplaceServiceAccountGrantMethod = getReplaceServiceAccountGrantMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest, com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ReplaceServiceAccountGrant"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ReplaceServiceAccountGrant"))
              .build();
        }
      }
    }
    return getReplaceServiceAccountGrantMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest,
      com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse> getRotateServiceAccountIdentityMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RotateServiceAccountIdentity",
      requestType = com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest.class,
      responseType = com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest,
      com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse> getRotateServiceAccountIdentityMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest, com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse> getRotateServiceAccountIdentityMethod;
    if ((getRotateServiceAccountIdentityMethod = AuthnServiceGrpc.getRotateServiceAccountIdentityMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRotateServiceAccountIdentityMethod = AuthnServiceGrpc.getRotateServiceAccountIdentityMethod) == null) {
          AuthnServiceGrpc.getRotateServiceAccountIdentityMethod = getRotateServiceAccountIdentityMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest, com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RotateServiceAccountIdentity"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RotateServiceAccountIdentity"))
              .build();
        }
      }
    }
    return getRotateServiceAccountIdentityMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse> getTransferServiceAccountGrantMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "TransferServiceAccountGrant",
      requestType = com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest.class,
      responseType = com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse> getTransferServiceAccountGrantMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest, com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse> getTransferServiceAccountGrantMethod;
    if ((getTransferServiceAccountGrantMethod = AuthnServiceGrpc.getTransferServiceAccountGrantMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getTransferServiceAccountGrantMethod = AuthnServiceGrpc.getTransferServiceAccountGrantMethod) == null) {
          AuthnServiceGrpc.getTransferServiceAccountGrantMethod = getTransferServiceAccountGrantMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest, com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "TransferServiceAccountGrant"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("TransferServiceAccountGrant"))
              .build();
        }
      }
    }
    return getTransferServiceAccountGrantMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse> getRevokeServiceAccountGrantMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RevokeServiceAccountGrant",
      requestType = com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest.class,
      responseType = com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest,
      com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse> getRevokeServiceAccountGrantMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest, com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse> getRevokeServiceAccountGrantMethod;
    if ((getRevokeServiceAccountGrantMethod = AuthnServiceGrpc.getRevokeServiceAccountGrantMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRevokeServiceAccountGrantMethod = AuthnServiceGrpc.getRevokeServiceAccountGrantMethod) == null) {
          AuthnServiceGrpc.getRevokeServiceAccountGrantMethod = getRevokeServiceAccountGrantMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest, com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RevokeServiceAccountGrant"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RevokeServiceAccountGrant"))
              .build();
        }
      }
    }
    return getRevokeServiceAccountGrantMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateCertificateBindingRequest,
      com.udb.core.authn.services.v1.CreateCertificateBindingResponse> getCreateCertificateBindingMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "CreateCertificateBinding",
      requestType = com.udb.core.authn.services.v1.CreateCertificateBindingRequest.class,
      responseType = com.udb.core.authn.services.v1.CreateCertificateBindingResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateCertificateBindingRequest,
      com.udb.core.authn.services.v1.CreateCertificateBindingResponse> getCreateCertificateBindingMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateCertificateBindingRequest, com.udb.core.authn.services.v1.CreateCertificateBindingResponse> getCreateCertificateBindingMethod;
    if ((getCreateCertificateBindingMethod = AuthnServiceGrpc.getCreateCertificateBindingMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getCreateCertificateBindingMethod = AuthnServiceGrpc.getCreateCertificateBindingMethod) == null) {
          AuthnServiceGrpc.getCreateCertificateBindingMethod = getCreateCertificateBindingMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.CreateCertificateBindingRequest, com.udb.core.authn.services.v1.CreateCertificateBindingResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "CreateCertificateBinding"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateCertificateBindingRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateCertificateBindingResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("CreateCertificateBinding"))
              .build();
        }
      }
    }
    return getCreateCertificateBindingMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListCertificateBindingsRequest,
      com.udb.core.authn.services.v1.ListCertificateBindingsResponse> getListCertificateBindingsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListCertificateBindings",
      requestType = com.udb.core.authn.services.v1.ListCertificateBindingsRequest.class,
      responseType = com.udb.core.authn.services.v1.ListCertificateBindingsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListCertificateBindingsRequest,
      com.udb.core.authn.services.v1.ListCertificateBindingsResponse> getListCertificateBindingsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListCertificateBindingsRequest, com.udb.core.authn.services.v1.ListCertificateBindingsResponse> getListCertificateBindingsMethod;
    if ((getListCertificateBindingsMethod = AuthnServiceGrpc.getListCertificateBindingsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListCertificateBindingsMethod = AuthnServiceGrpc.getListCertificateBindingsMethod) == null) {
          AuthnServiceGrpc.getListCertificateBindingsMethod = getListCertificateBindingsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListCertificateBindingsRequest, com.udb.core.authn.services.v1.ListCertificateBindingsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListCertificateBindings"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListCertificateBindingsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListCertificateBindingsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListCertificateBindings"))
              .build();
        }
      }
    }
    return getListCertificateBindingsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeCertificateBindingRequest,
      com.udb.core.authn.services.v1.RevokeCertificateBindingResponse> getRevokeCertificateBindingMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RevokeCertificateBinding",
      requestType = com.udb.core.authn.services.v1.RevokeCertificateBindingRequest.class,
      responseType = com.udb.core.authn.services.v1.RevokeCertificateBindingResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeCertificateBindingRequest,
      com.udb.core.authn.services.v1.RevokeCertificateBindingResponse> getRevokeCertificateBindingMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeCertificateBindingRequest, com.udb.core.authn.services.v1.RevokeCertificateBindingResponse> getRevokeCertificateBindingMethod;
    if ((getRevokeCertificateBindingMethod = AuthnServiceGrpc.getRevokeCertificateBindingMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRevokeCertificateBindingMethod = AuthnServiceGrpc.getRevokeCertificateBindingMethod) == null) {
          AuthnServiceGrpc.getRevokeCertificateBindingMethod = getRevokeCertificateBindingMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RevokeCertificateBindingRequest, com.udb.core.authn.services.v1.RevokeCertificateBindingResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RevokeCertificateBinding"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeCertificateBindingRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeCertificateBindingResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RevokeCertificateBinding"))
              .build();
        }
      }
    }
    return getRevokeCertificateBindingMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest,
      com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse> getCreateServiceAccountTenantMembershipMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "CreateServiceAccountTenantMembership",
      requestType = com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest.class,
      responseType = com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest,
      com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse> getCreateServiceAccountTenantMembershipMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest, com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse> getCreateServiceAccountTenantMembershipMethod;
    if ((getCreateServiceAccountTenantMembershipMethod = AuthnServiceGrpc.getCreateServiceAccountTenantMembershipMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getCreateServiceAccountTenantMembershipMethod = AuthnServiceGrpc.getCreateServiceAccountTenantMembershipMethod) == null) {
          AuthnServiceGrpc.getCreateServiceAccountTenantMembershipMethod = getCreateServiceAccountTenantMembershipMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest, com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "CreateServiceAccountTenantMembership"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("CreateServiceAccountTenantMembership"))
              .build();
        }
      }
    }
    return getCreateServiceAccountTenantMembershipMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest,
      com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse> getListServiceAccountTenantMembershipsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListServiceAccountTenantMemberships",
      requestType = com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest.class,
      responseType = com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest,
      com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse> getListServiceAccountTenantMembershipsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest, com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse> getListServiceAccountTenantMembershipsMethod;
    if ((getListServiceAccountTenantMembershipsMethod = AuthnServiceGrpc.getListServiceAccountTenantMembershipsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListServiceAccountTenantMembershipsMethod = AuthnServiceGrpc.getListServiceAccountTenantMembershipsMethod) == null) {
          AuthnServiceGrpc.getListServiceAccountTenantMembershipsMethod = getListServiceAccountTenantMembershipsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest, com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListServiceAccountTenantMemberships"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListServiceAccountTenantMemberships"))
              .build();
        }
      }
    }
    return getListServiceAccountTenantMembershipsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest,
      com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse> getRevokeServiceAccountTenantMembershipMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RevokeServiceAccountTenantMembership",
      requestType = com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest.class,
      responseType = com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest,
      com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse> getRevokeServiceAccountTenantMembershipMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest, com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse> getRevokeServiceAccountTenantMembershipMethod;
    if ((getRevokeServiceAccountTenantMembershipMethod = AuthnServiceGrpc.getRevokeServiceAccountTenantMembershipMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRevokeServiceAccountTenantMembershipMethod = AuthnServiceGrpc.getRevokeServiceAccountTenantMembershipMethod) == null) {
          AuthnServiceGrpc.getRevokeServiceAccountTenantMembershipMethod = getRevokeServiceAccountTenantMembershipMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest, com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RevokeServiceAccountTenantMembership"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RevokeServiceAccountTenantMembership"))
              .build();
        }
      }
    }
    return getRevokeServiceAccountTenantMembershipMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest,
      com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse> getListOwnTenantMembershipsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListOwnTenantMemberships",
      requestType = com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest.class,
      responseType = com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest,
      com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse> getListOwnTenantMembershipsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest, com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse> getListOwnTenantMembershipsMethod;
    if ((getListOwnTenantMembershipsMethod = AuthnServiceGrpc.getListOwnTenantMembershipsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListOwnTenantMembershipsMethod = AuthnServiceGrpc.getListOwnTenantMembershipsMethod) == null) {
          AuthnServiceGrpc.getListOwnTenantMembershipsMethod = getListOwnTenantMembershipsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest, com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListOwnTenantMemberships"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListOwnTenantMemberships"))
              .build();
        }
      }
    }
    return getListOwnTenantMembershipsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest,
      com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse> getExchangeServiceTokenForTenantMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ExchangeServiceTokenForTenant",
      requestType = com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest.class,
      responseType = com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest,
      com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse> getExchangeServiceTokenForTenantMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest, com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse> getExchangeServiceTokenForTenantMethod;
    if ((getExchangeServiceTokenForTenantMethod = AuthnServiceGrpc.getExchangeServiceTokenForTenantMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getExchangeServiceTokenForTenantMethod = AuthnServiceGrpc.getExchangeServiceTokenForTenantMethod) == null) {
          AuthnServiceGrpc.getExchangeServiceTokenForTenantMethod = getExchangeServiceTokenForTenantMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest, com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ExchangeServiceTokenForTenant"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ExchangeServiceTokenForTenant"))
              .build();
        }
      }
    }
    return getExchangeServiceTokenForTenantMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ExchangeTokenForJobRequest,
      com.udb.core.authn.services.v1.ExchangeTokenForJobResponse> getExchangeTokenForJobMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ExchangeTokenForJob",
      requestType = com.udb.core.authn.services.v1.ExchangeTokenForJobRequest.class,
      responseType = com.udb.core.authn.services.v1.ExchangeTokenForJobResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ExchangeTokenForJobRequest,
      com.udb.core.authn.services.v1.ExchangeTokenForJobResponse> getExchangeTokenForJobMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ExchangeTokenForJobRequest, com.udb.core.authn.services.v1.ExchangeTokenForJobResponse> getExchangeTokenForJobMethod;
    if ((getExchangeTokenForJobMethod = AuthnServiceGrpc.getExchangeTokenForJobMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getExchangeTokenForJobMethod = AuthnServiceGrpc.getExchangeTokenForJobMethod) == null) {
          AuthnServiceGrpc.getExchangeTokenForJobMethod = getExchangeTokenForJobMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ExchangeTokenForJobRequest, com.udb.core.authn.services.v1.ExchangeTokenForJobResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ExchangeTokenForJob"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ExchangeTokenForJobRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ExchangeTokenForJobResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ExchangeTokenForJob"))
              .build();
        }
      }
    }
    return getExchangeTokenForJobMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest,
      com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse> getPutTenantAuthPolicyMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "PutTenantAuthPolicy",
      requestType = com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest.class,
      responseType = com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest,
      com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse> getPutTenantAuthPolicyMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest, com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse> getPutTenantAuthPolicyMethod;
    if ((getPutTenantAuthPolicyMethod = AuthnServiceGrpc.getPutTenantAuthPolicyMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getPutTenantAuthPolicyMethod = AuthnServiceGrpc.getPutTenantAuthPolicyMethod) == null) {
          AuthnServiceGrpc.getPutTenantAuthPolicyMethod = getPutTenantAuthPolicyMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest, com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "PutTenantAuthPolicy"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("PutTenantAuthPolicy"))
              .build();
        }
      }
    }
    return getPutTenantAuthPolicyMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest,
      com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse> getGetTenantAuthPolicyMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetTenantAuthPolicy",
      requestType = com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest.class,
      responseType = com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest,
      com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse> getGetTenantAuthPolicyMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest, com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse> getGetTenantAuthPolicyMethod;
    if ((getGetTenantAuthPolicyMethod = AuthnServiceGrpc.getGetTenantAuthPolicyMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetTenantAuthPolicyMethod = AuthnServiceGrpc.getGetTenantAuthPolicyMethod) == null) {
          AuthnServiceGrpc.getGetTenantAuthPolicyMethod = getGetTenantAuthPolicyMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest, com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetTenantAuthPolicy"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetTenantAuthPolicy"))
              .build();
        }
      }
    }
    return getGetTenantAuthPolicyMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendLoginOtpRequest,
      com.udb.core.authn.services.v1.SendLoginOtpResponse> getSendLoginOtpMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "SendLoginOtp",
      requestType = com.udb.core.authn.services.v1.SendLoginOtpRequest.class,
      responseType = com.udb.core.authn.services.v1.SendLoginOtpResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendLoginOtpRequest,
      com.udb.core.authn.services.v1.SendLoginOtpResponse> getSendLoginOtpMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.SendLoginOtpRequest, com.udb.core.authn.services.v1.SendLoginOtpResponse> getSendLoginOtpMethod;
    if ((getSendLoginOtpMethod = AuthnServiceGrpc.getSendLoginOtpMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getSendLoginOtpMethod = AuthnServiceGrpc.getSendLoginOtpMethod) == null) {
          AuthnServiceGrpc.getSendLoginOtpMethod = getSendLoginOtpMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.SendLoginOtpRequest, com.udb.core.authn.services.v1.SendLoginOtpResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "SendLoginOtp"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SendLoginOtpRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.SendLoginOtpResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("SendLoginOtp"))
              .build();
        }
      }
    }
    return getSendLoginOtpMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginWithOtpRequest,
      com.udb.core.authn.services.v1.LoginWithOtpResponse> getLoginWithOtpMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "LoginWithOtp",
      requestType = com.udb.core.authn.services.v1.LoginWithOtpRequest.class,
      responseType = com.udb.core.authn.services.v1.LoginWithOtpResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginWithOtpRequest,
      com.udb.core.authn.services.v1.LoginWithOtpResponse> getLoginWithOtpMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginWithOtpRequest, com.udb.core.authn.services.v1.LoginWithOtpResponse> getLoginWithOtpMethod;
    if ((getLoginWithOtpMethod = AuthnServiceGrpc.getLoginWithOtpMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getLoginWithOtpMethod = AuthnServiceGrpc.getLoginWithOtpMethod) == null) {
          AuthnServiceGrpc.getLoginWithOtpMethod = getLoginWithOtpMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.LoginWithOtpRequest, com.udb.core.authn.services.v1.LoginWithOtpResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "LoginWithOtp"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.LoginWithOtpRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.LoginWithOtpResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("LoginWithOtp"))
              .build();
        }
      }
    }
    return getLoginWithOtpMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartOidcLoginRequest,
      com.udb.core.authn.services.v1.StartOidcLoginResponse> getStartOidcLoginMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "StartOidcLogin",
      requestType = com.udb.core.authn.services.v1.StartOidcLoginRequest.class,
      responseType = com.udb.core.authn.services.v1.StartOidcLoginResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartOidcLoginRequest,
      com.udb.core.authn.services.v1.StartOidcLoginResponse> getStartOidcLoginMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartOidcLoginRequest, com.udb.core.authn.services.v1.StartOidcLoginResponse> getStartOidcLoginMethod;
    if ((getStartOidcLoginMethod = AuthnServiceGrpc.getStartOidcLoginMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getStartOidcLoginMethod = AuthnServiceGrpc.getStartOidcLoginMethod) == null) {
          AuthnServiceGrpc.getStartOidcLoginMethod = getStartOidcLoginMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.StartOidcLoginRequest, com.udb.core.authn.services.v1.StartOidcLoginResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "StartOidcLogin"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartOidcLoginRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartOidcLoginResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("StartOidcLogin"))
              .build();
        }
      }
    }
    return getStartOidcLoginMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishOidcLoginRequest,
      com.udb.core.authn.services.v1.FinishOidcLoginResponse> getFinishOidcLoginMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "FinishOidcLogin",
      requestType = com.udb.core.authn.services.v1.FinishOidcLoginRequest.class,
      responseType = com.udb.core.authn.services.v1.FinishOidcLoginResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishOidcLoginRequest,
      com.udb.core.authn.services.v1.FinishOidcLoginResponse> getFinishOidcLoginMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.FinishOidcLoginRequest, com.udb.core.authn.services.v1.FinishOidcLoginResponse> getFinishOidcLoginMethod;
    if ((getFinishOidcLoginMethod = AuthnServiceGrpc.getFinishOidcLoginMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getFinishOidcLoginMethod = AuthnServiceGrpc.getFinishOidcLoginMethod) == null) {
          AuthnServiceGrpc.getFinishOidcLoginMethod = getFinishOidcLoginMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.FinishOidcLoginRequest, com.udb.core.authn.services.v1.FinishOidcLoginResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "FinishOidcLogin"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.FinishOidcLoginRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.FinishOidcLoginResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("FinishOidcLogin"))
              .build();
        }
      }
    }
    return getFinishOidcLoginMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest,
      com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse> getLoginWithOidcIdTokenMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "LoginWithOidcIdToken",
      requestType = com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest.class,
      responseType = com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest,
      com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse> getLoginWithOidcIdTokenMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest, com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse> getLoginWithOidcIdTokenMethod;
    if ((getLoginWithOidcIdTokenMethod = AuthnServiceGrpc.getLoginWithOidcIdTokenMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getLoginWithOidcIdTokenMethod = AuthnServiceGrpc.getLoginWithOidcIdTokenMethod) == null) {
          AuthnServiceGrpc.getLoginWithOidcIdTokenMethod = getLoginWithOidcIdTokenMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest, com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "LoginWithOidcIdToken"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("LoginWithOidcIdToken"))
              .build();
        }
      }
    }
    return getLoginWithOidcIdTokenMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateInvitationRequest,
      com.udb.core.authn.services.v1.CreateInvitationResponse> getCreateInvitationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "CreateInvitation",
      requestType = com.udb.core.authn.services.v1.CreateInvitationRequest.class,
      responseType = com.udb.core.authn.services.v1.CreateInvitationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateInvitationRequest,
      com.udb.core.authn.services.v1.CreateInvitationResponse> getCreateInvitationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CreateInvitationRequest, com.udb.core.authn.services.v1.CreateInvitationResponse> getCreateInvitationMethod;
    if ((getCreateInvitationMethod = AuthnServiceGrpc.getCreateInvitationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getCreateInvitationMethod = AuthnServiceGrpc.getCreateInvitationMethod) == null) {
          AuthnServiceGrpc.getCreateInvitationMethod = getCreateInvitationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.CreateInvitationRequest, com.udb.core.authn.services.v1.CreateInvitationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "CreateInvitation"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateInvitationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CreateInvitationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("CreateInvitation"))
              .build();
        }
      }
    }
    return getCreateInvitationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListInvitationsRequest,
      com.udb.core.authn.services.v1.ListInvitationsResponse> getListInvitationsMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListInvitations",
      requestType = com.udb.core.authn.services.v1.ListInvitationsRequest.class,
      responseType = com.udb.core.authn.services.v1.ListInvitationsResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListInvitationsRequest,
      com.udb.core.authn.services.v1.ListInvitationsResponse> getListInvitationsMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ListInvitationsRequest, com.udb.core.authn.services.v1.ListInvitationsResponse> getListInvitationsMethod;
    if ((getListInvitationsMethod = AuthnServiceGrpc.getListInvitationsMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getListInvitationsMethod = AuthnServiceGrpc.getListInvitationsMethod) == null) {
          AuthnServiceGrpc.getListInvitationsMethod = getListInvitationsMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ListInvitationsRequest, com.udb.core.authn.services.v1.ListInvitationsResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListInvitations"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListInvitationsRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ListInvitationsResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ListInvitations"))
              .build();
        }
      }
    }
    return getListInvitationsMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeInvitationRequest,
      com.udb.core.authn.services.v1.RevokeInvitationResponse> getRevokeInvitationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RevokeInvitation",
      requestType = com.udb.core.authn.services.v1.RevokeInvitationRequest.class,
      responseType = com.udb.core.authn.services.v1.RevokeInvitationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeInvitationRequest,
      com.udb.core.authn.services.v1.RevokeInvitationResponse> getRevokeInvitationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.RevokeInvitationRequest, com.udb.core.authn.services.v1.RevokeInvitationResponse> getRevokeInvitationMethod;
    if ((getRevokeInvitationMethod = AuthnServiceGrpc.getRevokeInvitationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getRevokeInvitationMethod = AuthnServiceGrpc.getRevokeInvitationMethod) == null) {
          AuthnServiceGrpc.getRevokeInvitationMethod = getRevokeInvitationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.RevokeInvitationRequest, com.udb.core.authn.services.v1.RevokeInvitationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RevokeInvitation"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeInvitationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.RevokeInvitationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("RevokeInvitation"))
              .build();
        }
      }
    }
    return getRevokeInvitationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResendInvitationRequest,
      com.udb.core.authn.services.v1.ResendInvitationResponse> getResendInvitationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ResendInvitation",
      requestType = com.udb.core.authn.services.v1.ResendInvitationRequest.class,
      responseType = com.udb.core.authn.services.v1.ResendInvitationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResendInvitationRequest,
      com.udb.core.authn.services.v1.ResendInvitationResponse> getResendInvitationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ResendInvitationRequest, com.udb.core.authn.services.v1.ResendInvitationResponse> getResendInvitationMethod;
    if ((getResendInvitationMethod = AuthnServiceGrpc.getResendInvitationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getResendInvitationMethod = AuthnServiceGrpc.getResendInvitationMethod) == null) {
          AuthnServiceGrpc.getResendInvitationMethod = getResendInvitationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ResendInvitationRequest, com.udb.core.authn.services.v1.ResendInvitationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ResendInvitation"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ResendInvitationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ResendInvitationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ResendInvitation"))
              .build();
        }
      }
    }
    return getResendInvitationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetInvitationRequest,
      com.udb.core.authn.services.v1.GetInvitationResponse> getGetInvitationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetInvitation",
      requestType = com.udb.core.authn.services.v1.GetInvitationRequest.class,
      responseType = com.udb.core.authn.services.v1.GetInvitationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetInvitationRequest,
      com.udb.core.authn.services.v1.GetInvitationResponse> getGetInvitationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetInvitationRequest, com.udb.core.authn.services.v1.GetInvitationResponse> getGetInvitationMethod;
    if ((getGetInvitationMethod = AuthnServiceGrpc.getGetInvitationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetInvitationMethod = AuthnServiceGrpc.getGetInvitationMethod) == null) {
          AuthnServiceGrpc.getGetInvitationMethod = getGetInvitationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetInvitationRequest, com.udb.core.authn.services.v1.GetInvitationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetInvitation"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetInvitationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetInvitationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetInvitation"))
              .build();
        }
      }
    }
    return getGetInvitationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest,
      com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse> getStartInvitationAcceptanceMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "StartInvitationAcceptance",
      requestType = com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest.class,
      responseType = com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest,
      com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse> getStartInvitationAcceptanceMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest, com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse> getStartInvitationAcceptanceMethod;
    if ((getStartInvitationAcceptanceMethod = AuthnServiceGrpc.getStartInvitationAcceptanceMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getStartInvitationAcceptanceMethod = AuthnServiceGrpc.getStartInvitationAcceptanceMethod) == null) {
          AuthnServiceGrpc.getStartInvitationAcceptanceMethod = getStartInvitationAcceptanceMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest, com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "StartInvitationAcceptance"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("StartInvitationAcceptance"))
              .build();
        }
      }
    }
    return getStartInvitationAcceptanceMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AcceptInvitationRequest,
      com.udb.core.authn.services.v1.AcceptInvitationResponse> getAcceptInvitationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "AcceptInvitation",
      requestType = com.udb.core.authn.services.v1.AcceptInvitationRequest.class,
      responseType = com.udb.core.authn.services.v1.AcceptInvitationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AcceptInvitationRequest,
      com.udb.core.authn.services.v1.AcceptInvitationResponse> getAcceptInvitationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.AcceptInvitationRequest, com.udb.core.authn.services.v1.AcceptInvitationResponse> getAcceptInvitationMethod;
    if ((getAcceptInvitationMethod = AuthnServiceGrpc.getAcceptInvitationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getAcceptInvitationMethod = AuthnServiceGrpc.getAcceptInvitationMethod) == null) {
          AuthnServiceGrpc.getAcceptInvitationMethod = getAcceptInvitationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.AcceptInvitationRequest, com.udb.core.authn.services.v1.AcceptInvitationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "AcceptInvitation"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AcceptInvitationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.AcceptInvitationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("AcceptInvitation"))
              .build();
        }
      }
    }
    return getAcceptInvitationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CheckStepUpRequest,
      com.udb.core.authn.services.v1.CheckStepUpResponse> getCheckStepUpMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "CheckStepUp",
      requestType = com.udb.core.authn.services.v1.CheckStepUpRequest.class,
      responseType = com.udb.core.authn.services.v1.CheckStepUpResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CheckStepUpRequest,
      com.udb.core.authn.services.v1.CheckStepUpResponse> getCheckStepUpMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.CheckStepUpRequest, com.udb.core.authn.services.v1.CheckStepUpResponse> getCheckStepUpMethod;
    if ((getCheckStepUpMethod = AuthnServiceGrpc.getCheckStepUpMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getCheckStepUpMethod = AuthnServiceGrpc.getCheckStepUpMethod) == null) {
          AuthnServiceGrpc.getCheckStepUpMethod = getCheckStepUpMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.CheckStepUpRequest, com.udb.core.authn.services.v1.CheckStepUpResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "CheckStepUp"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CheckStepUpRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.CheckStepUpResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("CheckStepUp"))
              .build();
        }
      }
    }
    return getCheckStepUpMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse> getStartDeviceAuthorizationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "StartDeviceAuthorization",
      requestType = com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest.class,
      responseType = com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse> getStartDeviceAuthorizationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest, com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse> getStartDeviceAuthorizationMethod;
    if ((getStartDeviceAuthorizationMethod = AuthnServiceGrpc.getStartDeviceAuthorizationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getStartDeviceAuthorizationMethod = AuthnServiceGrpc.getStartDeviceAuthorizationMethod) == null) {
          AuthnServiceGrpc.getStartDeviceAuthorizationMethod = getStartDeviceAuthorizationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest, com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "StartDeviceAuthorization"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("StartDeviceAuthorization"))
              .build();
        }
      }
    }
    return getStartDeviceAuthorizationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse> getGetDeviceAuthorizationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetDeviceAuthorization",
      requestType = com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest.class,
      responseType = com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse> getGetDeviceAuthorizationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest, com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse> getGetDeviceAuthorizationMethod;
    if ((getGetDeviceAuthorizationMethod = AuthnServiceGrpc.getGetDeviceAuthorizationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getGetDeviceAuthorizationMethod = AuthnServiceGrpc.getGetDeviceAuthorizationMethod) == null) {
          AuthnServiceGrpc.getGetDeviceAuthorizationMethod = getGetDeviceAuthorizationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest, com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetDeviceAuthorization"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("GetDeviceAuthorization"))
              .build();
        }
      }
    }
    return getGetDeviceAuthorizationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse> getApproveDeviceAuthorizationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ApproveDeviceAuthorization",
      requestType = com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest.class,
      responseType = com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse> getApproveDeviceAuthorizationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest, com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse> getApproveDeviceAuthorizationMethod;
    if ((getApproveDeviceAuthorizationMethod = AuthnServiceGrpc.getApproveDeviceAuthorizationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getApproveDeviceAuthorizationMethod = AuthnServiceGrpc.getApproveDeviceAuthorizationMethod) == null) {
          AuthnServiceGrpc.getApproveDeviceAuthorizationMethod = getApproveDeviceAuthorizationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest, com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ApproveDeviceAuthorization"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("ApproveDeviceAuthorization"))
              .build();
        }
      }
    }
    return getApproveDeviceAuthorizationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse> getDenyDeviceAuthorizationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "DenyDeviceAuthorization",
      requestType = com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest.class,
      responseType = com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse> getDenyDeviceAuthorizationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest, com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse> getDenyDeviceAuthorizationMethod;
    if ((getDenyDeviceAuthorizationMethod = AuthnServiceGrpc.getDenyDeviceAuthorizationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getDenyDeviceAuthorizationMethod = AuthnServiceGrpc.getDenyDeviceAuthorizationMethod) == null) {
          AuthnServiceGrpc.getDenyDeviceAuthorizationMethod = getDenyDeviceAuthorizationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest, com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "DenyDeviceAuthorization"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("DenyDeviceAuthorization"))
              .build();
        }
      }
    }
    return getDenyDeviceAuthorizationMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse> getPollDeviceAuthorizationMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "PollDeviceAuthorization",
      requestType = com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest.class,
      responseType = com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest,
      com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse> getPollDeviceAuthorizationMethod() {
    io.grpc.MethodDescriptor<com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest, com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse> getPollDeviceAuthorizationMethod;
    if ((getPollDeviceAuthorizationMethod = AuthnServiceGrpc.getPollDeviceAuthorizationMethod) == null) {
      synchronized (AuthnServiceGrpc.class) {
        if ((getPollDeviceAuthorizationMethod = AuthnServiceGrpc.getPollDeviceAuthorizationMethod) == null) {
          AuthnServiceGrpc.getPollDeviceAuthorizationMethod = getPollDeviceAuthorizationMethod =
              io.grpc.MethodDescriptor.<com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest, com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "PollDeviceAuthorization"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AuthnServiceMethodDescriptorSupplier("PollDeviceAuthorization"))
              .build();
        }
      }
    }
    return getPollDeviceAuthorizationMethod;
  }

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static AuthnServiceStub newStub(io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<AuthnServiceStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<AuthnServiceStub>() {
        @java.lang.Override
        public AuthnServiceStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new AuthnServiceStub(channel, callOptions);
        }
      };
    return AuthnServiceStub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports all types of calls on the service
   */
  public static AuthnServiceBlockingV2Stub newBlockingV2Stub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<AuthnServiceBlockingV2Stub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<AuthnServiceBlockingV2Stub>() {
        @java.lang.Override
        public AuthnServiceBlockingV2Stub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new AuthnServiceBlockingV2Stub(channel, callOptions);
        }
      };
    return AuthnServiceBlockingV2Stub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static AuthnServiceBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<AuthnServiceBlockingStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<AuthnServiceBlockingStub>() {
        @java.lang.Override
        public AuthnServiceBlockingStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new AuthnServiceBlockingStub(channel, callOptions);
        }
      };
    return AuthnServiceBlockingStub.newStub(factory, channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary calls on the service
   */
  public static AuthnServiceFutureStub newFutureStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<AuthnServiceFutureStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<AuthnServiceFutureStub>() {
        @java.lang.Override
        public AuthnServiceFutureStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new AuthnServiceFutureStub(channel, callOptions);
        }
      };
    return AuthnServiceFutureStub.newStub(factory, channel);
  }

  /**
   * <pre>
   * ---------------------------------------------------------------------------
   * AuthnService — native and hybrid authentication for UDB-backed projects.
   * HTTP prefix: /v1/auth
   * URL conventions (Rule 07): snake_case paths, :&lt;verb&gt; custom method suffix, kebab-case query params.
   * Auth method routing is policy-driven. Typical deployments use server-side
   * sessions for browser clients, JWT for APIs/desktop/mobile clients, API keys
   * for service integrations, and external OIDC/SAML/JWT proofs for hybrid auth.
   * ---------------------------------------------------------------------------
   * </pre>
   */
  public interface AsyncService {

    /**
     * <pre>
     * ── User management (admin-only) ─────────────────────────────────────────
     * </pre>
     */
    default void createUser(com.udb.core.authn.services.v1.CreateUserRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateUserResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getCreateUserMethod(), responseObserver);
    }

    /**
     */
    default void getUser(com.udb.core.authn.services.v1.GetUserRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetUserResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetUserMethod(), responseObserver);
    }

    /**
     */
    default void listUsers(com.udb.core.authn.services.v1.ListUsersRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListUsersResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListUsersMethod(), responseObserver);
    }

    /**
     */
    default void updateUser(com.udb.core.authn.services.v1.UpdateUserRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.UpdateUserResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getUpdateUserMethod(), responseObserver);
    }

    /**
     */
    default void changeUserStatus(com.udb.core.authn.services.v1.ChangeUserStatusRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ChangeUserStatusResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getChangeUserStatusMethod(), responseObserver);
    }

    /**
     * <pre>
     * Erase a PERSON's account, as an admin of their tenant. In one transaction
     * the username, email, phone, name, attributes and credentials are replaced
     * or removed, every session and refresh family ends, roles and rules naming
     * the person go, and `udb.authn.user.erased.v1` is recorded. The account id
     * stays, deactivated for good, so records that name it remain valid; the
     * username and email are free again. Messages and, with delete_files, uploaded
     * files follow. The response lists what is left. Refused for a service account
     * and for the last active admin of the tenant. Repeating it is safe.
     * </pre>
     */
    default void eraseUser(com.udb.core.authn.services.v1.EraseUserRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EraseUserResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getEraseUserMethod(), responseObserver);
    }

    /**
     * <pre>
     * Admin-triggered password reset — sends email OTP to complete flow
     * </pre>
     */
    default void adminResetPassword(com.udb.core.authn.services.v1.AdminResetPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetPasswordResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAdminResetPasswordMethod(), responseObserver);
    }

    /**
     * <pre>
     * Set a SERVICE ACCOUNT's password, as an admin of its tenant. A service account has
     * no mailbox for the reset code AdminResetPassword sends, and ChangePassword needs the
     * current password, so an account whose password was lost could never sign in again.
     * Refused for a person. The account's sessions are revoked, and the change is audited.
     * </pre>
     */
    default void setServiceAccountPassword(com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getSetServiceAccountPasswordMethod(), responseObserver);
    }

    /**
     * <pre>
     * Give a PERSON a temporary password, as an admin of their tenant, for a
     * deployment that hands passwords over in person instead of by email. In one
     * transaction the password is stored, the account is marked
     * password_change_required, every session and refresh family of the account
     * is revoked, and `udb.authn.user.password.reset_by_admin.v1` is recorded
     * (never the password). No sign-in issues a token until the person calls
     * CompleteRequiredPasswordChange. Refused for a service account.
     * </pre>
     */
    default void adminSetTemporaryPassword(com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAdminSetTemporaryPasswordMethod(), responseObserver);
    }

    /**
     * <pre>
     * Replace an admin-issued temporary password with the user's own. Needs no
     * token (the account cannot get one yet): the temporary password is the
     * proof. Works only while the account is password_change_required; the new
     * password must satisfy the policy and differ from the temporary one. Issues
     * no token: Login afterwards with the new password.
     * </pre>
     */
    default void completeRequiredPasswordChange(com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getCompleteRequiredPasswordChangeMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── OTP ──────────────────────────────────────────────────────────────────
     * </pre>
     */
    default void sendOTP(com.udb.core.authn.services.v1.SendOTPRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendOTPResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getSendOTPMethod(), responseObserver);
    }

    /**
     */
    default void verifyOTP(com.udb.core.authn.services.v1.VerifyOTPRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyOTPResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getVerifyOTPMethod(), responseObserver);
    }

    /**
     */
    default void resendOTP(com.udb.core.authn.services.v1.ResendOTPRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResendOTPResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getResendOTPMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── Authentication ───────────────────────────────────────────────────────
     * </pre>
     */
    default void authenticate(com.udb.core.authn.services.v1.AuthnRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AuthnResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAuthenticateMethod(), responseObserver);
    }

    /**
     */
    default void login(com.udb.core.authn.services.v1.LoginRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getLoginMethod(), responseObserver);
    }

    /**
     */
    default void refreshToken(com.udb.core.authn.services.v1.RefreshTokenRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RefreshTokenResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRefreshTokenMethod(), responseObserver);
    }

    /**
     */
    default void logout(com.udb.core.authn.services.v1.LogoutRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LogoutResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getLogoutMethod(), responseObserver);
    }

    /**
     */
    default void changePassword(com.udb.core.authn.services.v1.ChangePasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ChangePasswordResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getChangePasswordMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── Token validation (called by gateway + per-service interceptors) ───────
     * </pre>
     */
    default void validateToken(com.udb.core.authn.services.v1.ValidateTokenRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ValidateTokenResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getValidateTokenMethod(), responseObserver);
    }

    /**
     * <pre>
     * Set or replace the caller's own quick-unlock PIN, after the current password
     * or a fresh second factor. People only. Needs no scope: it is the caller's
     * own account.
     * </pre>
     */
    default void setQuickUnlockPin(com.udb.core.authn.services.v1.SetQuickUnlockPinRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SetQuickUnlockPinResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getSetQuickUnlockPinMethod(), responseObserver);
    }

    /**
     * <pre>
     * Whether the calling, open session may be unlocked. Never signs anybody in,
     * issues or extends no token, is no second factor and no step-up. Wrong tries
     * are counted in the database; at the tenant's limit the PIN is locked until a
     * new full sign-in or an admin reset.
     * </pre>
     */
    default void verifyQuickUnlockPin(com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getVerifyQuickUnlockPinMethod(), responseObserver);
    }

    /**
     * <pre>
     * Remove the caller's own quick-unlock PIN.
     * </pre>
     */
    default void removeQuickUnlockPin(com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRemoveQuickUnlockPinMethod(), responseObserver);
    }

    /**
     * <pre>
     * A tenant admin clears a person's PIN. The admin never sets or learns one.
     * </pre>
     */
    default void adminResetQuickUnlockPin(com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAdminResetQuickUnlockPinMethod(), responseObserver);
    }

    /**
     * <pre>
     * Whether a PIN is set and locked: the person's own, or for a tenant admin
     * another person's. Never the hash.
     * </pre>
     */
    default void getQuickUnlockPinStatus(com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetQuickUnlockPinStatusMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── Session management ───────────────────────────────────────────────────
     * </pre>
     */
    default void createSession(com.udb.core.authn.services.v1.CreateSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateSessionResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getCreateSessionMethod(), responseObserver);
    }

    /**
     */
    default void refreshSession(com.udb.core.authn.services.v1.RefreshSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RefreshSessionResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRefreshSessionMethod(), responseObserver);
    }

    /**
     */
    default void getSession(com.udb.core.authn.services.v1.GetSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetSessionResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetSessionMethod(), responseObserver);
    }

    /**
     */
    default void listSessions(com.udb.core.authn.services.v1.ListSessionsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListSessionsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListSessionsMethod(), responseObserver);
    }

    /**
     */
    default void revokeSession(com.udb.core.authn.services.v1.RevokeSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeSessionResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRevokeSessionMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── CSRF (server-side sessions only) ────────────────────────────────────
     * </pre>
     */
    default void validateCSRF(com.udb.core.authn.services.v1.ValidateCSRFRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ValidateCSRFResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getValidateCSRFMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── MFA enrollment ───────────────────────────────────────────────────────
     * Step 1: initiate enrollment. TOTP returns the secret and QR URI; SMS_OTP
     * sends a code to the user's verified phone and returns verify_otp_id. SMS
     * needs a tenant MFA policy with allow_sms=true.
     * </pre>
     */
    default void enrollMFA(com.udb.core.authn.services.v1.EnrollMFARequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EnrollMFAResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getEnrollMFAMethod(), responseObserver);
    }

    /**
     * <pre>
     * Step 2: confirm with the first authenticator-app code, or the SMS code plus
     * the verify_otp_id from step 1
     * </pre>
     */
    default void confirmMFAEnrollment(com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getConfirmMFAEnrollmentMethod(), responseObserver);
    }

    /**
     * <pre>
     * Generate a fresh set of single-use MFA recovery/backup codes (returned once;
     * any prior codes for the user are invalidated).
     * </pre>
     */
    default void generateRecoveryCodes(com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGenerateRecoveryCodesMethod(), responseObserver);
    }

    /**
     * <pre>
     * Set the per-tenant MFA enforcement policy.
     * </pre>
     */
    default void putMfaPolicy(com.udb.core.authn.services.v1.PutMfaPolicyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PutMfaPolicyResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getPutMfaPolicyMethod(), responseObserver);
    }

    /**
     * <pre>
     * Read the per-tenant MFA enforcement policy.
     * </pre>
     */
    default void getMfaPolicy(com.udb.core.authn.services.v1.GetMfaPolicyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetMfaPolicyResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetMfaPolicyMethod(), responseObserver);
    }

    /**
     * <pre>
     * User-initiated password reset: issues a PASSWORD_RESET OTP (delivered to the
     * account's channel). Public — no bearer required.
     * </pre>
     */
    default void forgotPassword(com.udb.core.authn.services.v1.ForgotPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ForgotPasswordResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getForgotPasswordMethod(), responseObserver);
    }

    /**
     * <pre>
     * Complete a password reset with the OTP from ForgotPassword (no current
     * password required). Public — the OTP is the proof of control.
     * </pre>
     */
    default void resetPassword(com.udb.core.authn.services.v1.ResetPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResetPasswordResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getResetPasswordMethod(), responseObserver);
    }

    /**
     * <pre>
     * OAuth2-style token introspection for a UDB-issued JWT.
     * </pre>
     */
    default void introspectToken(com.udb.core.authn.services.v1.IntrospectTokenRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.IntrospectTokenResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getIntrospectTokenMethod(), responseObserver);
    }

    /**
     * <pre>
     * Set the user's phone number and send an SMS verification OTP. Complete with
     * VerifyOTP (the response is verified the same way as email).
     * </pre>
     */
    default void sendPhoneVerification(com.udb.core.authn.services.v1.SendPhoneVerificationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendPhoneVerificationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getSendPhoneVerificationMethod(), responseObserver);
    }

    /**
     * <pre>
     * JSON Web Key Set for verifying UDB-issued JWTs. Public.
     * </pre>
     */
    default void getJwks(com.udb.core.authn.services.v1.GetJwksRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetJwksResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetJwksMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── WebAuthn / passkeys ─────────────────────────────────────────────────
     * </pre>
     */
    default void startWebAuthnRegistration(com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getStartWebAuthnRegistrationMethod(), responseObserver);
    }

    /**
     */
    default void finishWebAuthnRegistration(com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getFinishWebAuthnRegistrationMethod(), responseObserver);
    }

    /**
     */
    default void startWebAuthnAuthentication(com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getStartWebAuthnAuthenticationMethod(), responseObserver);
    }

    /**
     */
    default void finishWebAuthnAuthentication(com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getFinishWebAuthnAuthenticationMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── Device + session revocation lifecycle (Phase 3 / I2.4) ───────────────
     * </pre>
     */
    default void listDevices(com.udb.core.authn.services.v1.ListDevicesRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListDevicesResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListDevicesMethod(), responseObserver);
    }

    /**
     */
    default void revokeDevice(com.udb.core.authn.services.v1.RevokeDeviceRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeDeviceResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRevokeDeviceMethod(), responseObserver);
    }

    /**
     */
    default void adminRevokeSession(com.udb.core.authn.services.v1.AdminRevokeSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeSessionResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAdminRevokeSessionMethod(), responseObserver);
    }

    /**
     */
    default void adminRevokeAllUserSessions(com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAdminRevokeAllUserSessionsMethod(), responseObserver);
    }

    /**
     */
    default void adminRevokeAllTenantSessions(com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAdminRevokeAllTenantSessionsMethod(), responseObserver);
    }

    /**
     */
    default void emergencyRevoke(com.udb.core.authn.services.v1.EmergencyRevokeRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EmergencyRevokeResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getEmergencyRevokeMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── MFA challenge + factor lifecycle (Phase 3 / I2.6) ────────────────────
     * </pre>
     */
    default void issueMfaChallenge(com.udb.core.authn.services.v1.IssueMfaChallengeRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.IssueMfaChallengeResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getIssueMfaChallengeMethod(), responseObserver);
    }

    /**
     */
    default void verifyMfaChallenge(com.udb.core.authn.services.v1.VerifyMfaChallengeRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyMfaChallengeResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getVerifyMfaChallengeMethod(), responseObserver);
    }

    /**
     */
    default void listMfaFactors(com.udb.core.authn.services.v1.ListMfaFactorsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListMfaFactorsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListMfaFactorsMethod(), responseObserver);
    }

    /**
     */
    default void disableMfaFactor(com.udb.core.authn.services.v1.DisableMfaFactorRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DisableMfaFactorResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getDisableMfaFactorMethod(), responseObserver);
    }

    /**
     */
    default void renamePasskey(com.udb.core.authn.services.v1.RenamePasskeyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RenamePasskeyResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRenamePasskeyMethod(), responseObserver);
    }

    /**
     */
    default void revokeRecoveryCodes(com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRevokeRecoveryCodesMethod(), responseObserver);
    }

    /**
     */
    default void adminResetMfa(com.udb.core.authn.services.v1.AdminResetMfaRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetMfaResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAdminResetMfaMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── WebAuthn enterprise credential lifecycle (Phase 3 / I2.7) ────────────
     * </pre>
     */
    default void listWebAuthnCredentials(com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListWebAuthnCredentialsMethod(), responseObserver);
    }

    /**
     */
    default void deleteWebAuthnCredential(com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getDeleteWebAuthnCredentialMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── Typed service-account grants + mTLS certificate bindings (UDB-AUTH-003/007) ──
     * Create the single typed grant for a service account: immutable service
     * identity, tenant/project binding, and operator-approved scopes.
     * Admin/owner/wildcard scopes are rejected at write time (fail closed).
     * </pre>
     */
    default void createServiceAccountGrant(com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getCreateServiceAccountGrantMethod(), responseObserver);
    }

    /**
     * <pre>
     * Read the current typed grant for a service account; NOT_FOUND when the
     * account has no grant (the account then cannot authenticate — fail closed).
     * </pre>
     */
    default void getServiceAccountGrant(com.udb.core.authn.services.v1.GetServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetServiceAccountGrantMethod(), responseObserver);
    }

    /**
     * <pre>
     * Page through the tenant's typed service-account grants (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    default void listServiceAccountGrants(com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListServiceAccountGrantsMethod(), responseObserver);
    }

    /**
     * <pre>
     * Replace a grant's approved scopes/project atomically, bumping `revision` so
     * dependent credentials and bindings detect staleness. A stale
     * expected_revision fails with FAILED_PRECONDITION (fail closed).
     * </pre>
     */
    default void replaceServiceAccountGrant(com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getReplaceServiceAccountGrantMethod(), responseObserver);
    }

    /**
     * <pre>
     * Rotate the immutable service identity through an explicit audited CAS.
     * The revision bump invalidates all API keys and certificate bindings
     * reviewed against the prior identity; already-issued service JWTs fail the
     * current-grant identity check immediately.
     * </pre>
     */
    default void rotateServiceAccountIdentity(com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRotateServiceAccountIdentityMethod(), responseObserver);
    }

    /**
     * <pre>
     * Atomically transfer an ACTIVE service-account grant (its stable
     * service_identity and approved scopes) from one service account to another,
     * under revision CAS. The grant row is re-pointed from `from_user_id` to
     * `to_user_id` in a single transaction, so neither the deployment-wide
     * service_identity unique index nor the per-user unique index is ever
     * violated, and no window exists in which no account owns the identity. The
     * source account is left with no grant (its credentials no longer resolve to
     * the identity); the move is a deterministic inverse of itself. This is the
     * supported recovery path when the currently-bound account's credentials are
     * unavailable, replacing a non-atomic rotate-then-create.
     * </pre>
     */
    default void transferServiceAccountGrant(com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getTransferServiceAccountGrantMethod(), responseObserver);
    }

    /**
     * <pre>
     * Revoke a service account's grant. The account (and every credential or
     * certificate binding that resolves through the grant) stops authenticating
     * immediately — fail closed, audited.
     * </pre>
     */
    default void revokeServiceAccountGrant(com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRevokeServiceAccountGrantMethod(), responseObserver);
    }

    /**
     * <pre>
     * Bind an mTLS certificate selector to a service account. The principal is
     * always derived from the account's CURRENT grant at request time (optionally
     * attenuated by scope_subset); an unknown or misbound certificate fails closed.
     * </pre>
     */
    default void createCertificateBinding(com.udb.core.authn.services.v1.CreateCertificateBindingRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateCertificateBindingResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getCreateCertificateBindingMethod(), responseObserver);
    }

    /**
     * <pre>
     * Page through the tenant's mTLS certificate bindings (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    default void listCertificateBindings(com.udb.core.authn.services.v1.ListCertificateBindingsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListCertificateBindingsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListCertificateBindingsMethod(), responseObserver);
    }

    /**
     * <pre>
     * Revoke a certificate binding. Certificates matching the selector stop
     * authenticating immediately — fail closed, audited.
     * </pre>
     */
    default void revokeCertificateBinding(com.udb.core.authn.services.v1.RevokeCertificateBindingRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeCertificateBindingResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRevokeCertificateBindingMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── Cross-tenant service tokens (service-account tenant memberships) ──
     * Approve a service account that lives in another (home) tenant to act in
     * the target tenant. The caller must administer the target tenant: an admin
     * of target_tenant_id itself, of its DIRECT parent tenant, or a platform
     * admin (a home-tenant admin alone cannot). An approval from the parent
     * tenant or a platform admin may only name scopes the service account's
     * ACTIVE home grant holds. The account must be an ACTIVE service account of
     * home_tenant_id with an ACTIVE typed grant. Scopes go through the service-scope validator; expires_at is
     * required and at most one year away. Written with its audit event in one
     * transaction, in both tenants' audit trails.
     * </pre>
     */
    default void createServiceAccountTenantMembership(com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getCreateServiceAccountTenantMembershipMethod(), responseObserver);
    }

    /**
     * <pre>
     * Page through the memberships approved in the target tenant, newest
     * first. Same callers as CreateServiceAccountTenantMembership.
     * </pre>
     */
    default void listServiceAccountTenantMemberships(com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListServiceAccountTenantMembershipsMethod(), responseObserver);
    }

    /**
     * <pre>
     * Revoke a membership of the target tenant (same callers as
     * CreateServiceAccountTenantMembership). Every token already minted
     * from it stops validating immediately (fail closed, audited in both
     * tenants).
     * </pre>
     */
    default void revokeServiceAccountTenantMembership(com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRevokeServiceAccountTenantMembershipMethod(), responseObserver);
    }

    /**
     * <pre>
     * Exchange a service account's HOME bearer for a short-lived access token
     * in a tenant that approved it (ServiceAccountTenantMembership). Service
     * accounts only, and never with a token minted by this RPC. The token's
     * subject is the service account, its tenant/project are the target, its
     * scopes are requested_scopes within the membership's approved scopes (all
     * of them when empty), its service identity is the home grant's, and it
     * carries `home_tenant_id` and the membership pin. Lifetime: at most 15
     * minutes and never past the membership's expiry; no refresh token, no
     * session. Every use re-checks the membership (ACTIVE, same revision), the
     * home grant and the account. No, expired or revoked membership: one
     * uniform PERMISSION_DENIED.
     * The tenants a service account can reach: its own ACTIVE, unexpired memberships,
     * whose home is the caller's tenant. Called with the same home service bearer and
     * scope as ExchangeServiceTokenForTenant, so a service can learn where to exchange.
     * </pre>
     */
    default void listOwnTenantMemberships(com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListOwnTenantMembershipsMethod(), responseObserver);
    }

    /**
     */
    default void exchangeServiceTokenForTenant(com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getExchangeServiceTokenForTenantMethod(), responseObserver);
    }

    /**
     * <pre>
     * Delegated job tokens (RFC 8693-style token exchange): a service exchanges
     * a user's current access token for a token a durable async job uses to act
     * for that user. The caller is a service account's own bearer whose ACTIVE
     * grant holds udb:token:delegate, in the SAME tenant as the user's token.
     * The user's token must be a valid, unexpired, unrevoked USER access token
     * (not a service, membership or delegated token). The minted token's
     * subject, tenant and project are the user's; its RFC 8693 `act` claim
     * names the service; it carries the requested purpose (signed, so the
     * purpose counts as verified), the job_id and `delegated: true`; its scopes
     * are those both the user's token and the service's grant allow (never
     * udb:token:delegate). Lifetime: ttl_seconds, at most
     * UDB_DELEGATED_TOKEN_MAX_TTL (24 hours by default); no refresh token, never
     * exchanged again. Every use re-checks that the user is active and not
     * revoked, that the jti is not revoked, and that the service still holds an
     * ACTIVE grant with udb:token:delegate. Every mint and use is audited
     * (udb.authn.token.delegated.v1, udb.authn.token.delegated.used.v1).
     * </pre>
     */
    default void exchangeTokenForJob(com.udb.core.authn.services.v1.ExchangeTokenForJobRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ExchangeTokenForJobResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getExchangeTokenForJobMethod(), responseObserver);
    }

    /**
     * <pre>
     * Replace the tenant's sign-in policy: whether passwords are required, the
     * channels sign-in codes may go over, the magic-link page and the step-up
     * rules. Only an administrator of that tenant (or a cross-tenant admin).
     * </pre>
     */
    default void putTenantAuthPolicy(com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getPutTenantAuthPolicyMethod(), responseObserver);
    }

    /**
     * <pre>
     * Read the tenant's sign-in policy (the defaults when none was written).
     * </pre>
     */
    default void getTenantAuthPolicy(com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetTenantAuthPolicyMethod(), responseObserver);
    }

    /**
     * <pre>
     * Send a one-time sign-in code (or, for EMAIL, a magic link) to a phone or
     * email address of the tenant. Public. The answer is the same whether or not
     * the address belongs to an account and whether or not the tenant enabled
     * the channel; only a real, enabled account is sent anything.
     * </pre>
     */
    default void sendLoginOtp(com.udb.core.authn.services.v1.SendLoginOtpRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendLoginOtpResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getSendLoginOtpMethod(), responseObserver);
    }

    /**
     * <pre>
     * Sign in with the code from SendLoginOtp (or the otp_id + code of a magic
     * link). Public. Returns the same credentials as Login: access token,
     * rotating refresh token, session and CSRF token.
     * </pre>
     */
    default void loginWithOtp(com.udb.core.authn.services.v1.LoginWithOtpRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginWithOtpResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getLoginWithOtpMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── 0.6.6 OIDC sign-in RPCs [OIDC] ──
     * "Sign in with Google / Microsoft / any OpenID provider" through a tenant
     * IdentityProvider (kind OIDC). Browser flow: StartOidcLogin returns the
     * provider's authorization URL (authorization code + PKCE S256 + nonce,
     * state stored server-side for 10 minutes, single use); the provider
     * redirects to an allowlisted redirect_uri with code + state, and
     * FinishOidcLogin exchanges the code, verifies the ID token and returns the
     * same credentials as Login. Native apps that already hold an ID token call
     * LoginWithOidcIdToken. Users resolve exactly like ResolveExternalIdentity:
     * an existing link, the provider's account-linking policy, or JIT
     * provisioning under its jit_policy.
     * </pre>
     */
    default void startOidcLogin(com.udb.core.authn.services.v1.StartOidcLoginRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartOidcLoginResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getStartOidcLoginMethod(), responseObserver);
    }

    /**
     */
    default void finishOidcLogin(com.udb.core.authn.services.v1.FinishOidcLoginRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishOidcLoginResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getFinishOidcLoginMethod(), responseObserver);
    }

    /**
     */
    default void loginWithOidcIdToken(com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getLoginWithOidcIdTokenMethod(), responseObserver);
    }

    /**
     * <pre>
     * ── 0.6.6 invitations RPCs [INVITATIONS] ──
     * Invite a person into the caller's tenant with a set of roles. The
     * invitee proves the invitation's channel on acceptance: an SMS or email
     * code sent to `address`, a sign-in with the tenant identity provider
     * (OIDC), or a new passkey (PASSKEY). SMS/EMAIL invitations are sent at
     * once (event `authn.invitation`, link from the tenant auth policy's
     * magic_link_base_url); the accept token is returned once and only its hash
     * is stored. Reserved platform roles are refused; organization_owner needs a
     * caller who holds it, or a cross-tenant admin.
     * </pre>
     */
    default void createInvitation(com.udb.core.authn.services.v1.CreateInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateInvitationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getCreateInvitationMethod(), responseObserver);
    }

    /**
     * <pre>
     * Page through the caller's tenant's invitations, newest first, optionally
     * by status.
     * </pre>
     */
    default void listInvitations(com.udb.core.authn.services.v1.ListInvitationsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListInvitationsResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListInvitationsMethod(), responseObserver);
    }

    /**
     * <pre>
     * Revoke a PENDING invitation of the caller's tenant: its link stops
     * working at once and the account acceptance had started for (if any) is
     * deleted. Already accepted, revoked or expired: revoked=false, nothing
     * changes.
     * </pre>
     */
    default void revokeInvitation(com.udb.core.authn.services.v1.RevokeInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeInvitationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRevokeInvitationMethod(), responseObserver);
    }

    /**
     * <pre>
     * Send a PENDING SMS/EMAIL invitation again with a NEW accept token (the
     * previous link stops working). At most 5 messages per invitation, at least
     * 60 seconds apart (RESOURCE_EXHAUSTED with a retry delay otherwise).
     * </pre>
     */
    default void resendInvitation(com.udb.core.authn.services.v1.ResendInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResendInvitationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getResendInvitationMethod(), responseObserver);
    }

    /**
     * <pre>
     * What an invitee sees before accepting: tenant name, channel, roles,
     * expiry and the masked address. Public. An unknown, expired, revoked or
     * accepted invitation, or a wrong token, is one identical refusal.
     * </pre>
     */
    default void getInvitation(com.udb.core.authn.services.v1.GetInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetInvitationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetInvitationMethod(), responseObserver);
    }

    /**
     * <pre>
     * Begin accepting an invitation. Public. SMS/EMAIL: sends a one-time code
     * to the invitation address (OTP cooldown applies). PASSKEY: returns
     * WebAuthn registration options. OIDC: returns the identity provider's
     * authorization URL. Same refusal as GetInvitation for an unusable
     * invitation.
     * </pre>
     */
    default void startInvitationAcceptance(com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getStartInvitationAcceptanceMethod(), responseObserver);
    }

    /**
     * <pre>
     * Accept an invitation with the channel proof. Public. Creates the ACTIVE
     * account in the invitation's tenant and project with the proven channel
     * verified (phone, email, linked identity or passkey), binds the invited
     * roles, marks the invitation ACCEPTED and signs the account in: the same
     * credentials as Login. An unusable invitation is the same refusal as
     * GetInvitation; a taken username is ALREADY_EXISTS on `username`.
     * </pre>
     */
    default void acceptInvitation(com.udb.core.authn.services.v1.AcceptInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AcceptInvitationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getAcceptInvitationMethod(), responseObserver);
    }

    /**
     * <pre>
     * Check a step-up token before a protected action. A resource server sends
     * the token the user got from VerifyMfaChallenge and the action it is about
     * to perform; the answer says whether the tenant's step-up rule for that
     * action is met: same action, an allowed second factor, proven recently
     * enough, by the calling user, in a session that is still live.
     * </pre>
     */
    default void checkStepUp(com.udb.core.authn.services.v1.CheckStepUpRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CheckStepUpResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getCheckStepUpMethod(), responseObserver);
    }

    /**
     * <pre>
     * Start signing in a device that has no browser or keyboard (OAuth 2.0 device
     * authorization grant, RFC 8628). Returns a secret device_code to poll with and
     * a short user_code to show. Both stop working after 10 minutes. Refused unless
     * the tenant's sign-in policy sets device_sign_in_enabled.
     * </pre>
     */
    default void startDeviceAuthorization(com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getStartDeviceAuthorizationMethod(), responseObserver);
    }

    /**
     * <pre>
     * Look up a user_code before deciding: which client and device asks, and from
     * where. The caller must be a signed-in person of the same tenant; any other code
     * is NOT_FOUND.
     * </pre>
     */
    default void getDeviceAuthorization(com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetDeviceAuthorizationMethod(), responseObserver);
    }

    /**
     * <pre>
     * Approve a device sign-in as the calling person. The device then gets one
     * ordinary session of that person. An account or tenant that needs a second
     * factor must have signed in with two factors or send a step-up token.
     * </pre>
     */
    default void approveDeviceAuthorization(com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getApproveDeviceAuthorizationMethod(), responseObserver);
    }

    /**
     * <pre>
     * Deny a device sign-in. The device's next poll answers ACCESS_DENIED.
     * </pre>
     */
    default void denyDeviceAuthorization(com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getDenyDeviceAuthorizationMethod(), responseObserver);
    }

    /**
     * <pre>
     * The device asks whether it was approved, no faster than interval_seconds.
     * Pending, too fast, denied and expired are answers in `status`, not errors.
     * APPROVED is answered once and carries the session; after that the device_code
     * is refused like an unknown one.
     * </pre>
     */
    default void pollDeviceAuthorization(com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getPollDeviceAuthorizationMethod(), responseObserver);
    }
  }

  /**
   * Base class for the server implementation of the service AuthnService.
   * <pre>
   * ---------------------------------------------------------------------------
   * AuthnService — native and hybrid authentication for UDB-backed projects.
   * HTTP prefix: /v1/auth
   * URL conventions (Rule 07): snake_case paths, :&lt;verb&gt; custom method suffix, kebab-case query params.
   * Auth method routing is policy-driven. Typical deployments use server-side
   * sessions for browser clients, JWT for APIs/desktop/mobile clients, API keys
   * for service integrations, and external OIDC/SAML/JWT proofs for hybrid auth.
   * ---------------------------------------------------------------------------
   * </pre>
   */
  public static abstract class AuthnServiceImplBase
      implements io.grpc.BindableService, AsyncService {

    @java.lang.Override public final io.grpc.ServerServiceDefinition bindService() {
      return AuthnServiceGrpc.bindService(this);
    }
  }

  /**
   * A stub to allow clients to do asynchronous rpc calls to service AuthnService.
   * <pre>
   * ---------------------------------------------------------------------------
   * AuthnService — native and hybrid authentication for UDB-backed projects.
   * HTTP prefix: /v1/auth
   * URL conventions (Rule 07): snake_case paths, :&lt;verb&gt; custom method suffix, kebab-case query params.
   * Auth method routing is policy-driven. Typical deployments use server-side
   * sessions for browser clients, JWT for APIs/desktop/mobile clients, API keys
   * for service integrations, and external OIDC/SAML/JWT proofs for hybrid auth.
   * ---------------------------------------------------------------------------
   * </pre>
   */
  public static final class AuthnServiceStub
      extends io.grpc.stub.AbstractAsyncStub<AuthnServiceStub> {
    private AuthnServiceStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected AuthnServiceStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new AuthnServiceStub(channel, callOptions);
    }

    /**
     * <pre>
     * ── User management (admin-only) ─────────────────────────────────────────
     * </pre>
     */
    public void createUser(com.udb.core.authn.services.v1.CreateUserRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateUserResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getCreateUserMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void getUser(com.udb.core.authn.services.v1.GetUserRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetUserResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetUserMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void listUsers(com.udb.core.authn.services.v1.ListUsersRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListUsersResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListUsersMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void updateUser(com.udb.core.authn.services.v1.UpdateUserRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.UpdateUserResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getUpdateUserMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void changeUserStatus(com.udb.core.authn.services.v1.ChangeUserStatusRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ChangeUserStatusResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getChangeUserStatusMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Erase a PERSON's account, as an admin of their tenant. In one transaction
     * the username, email, phone, name, attributes and credentials are replaced
     * or removed, every session and refresh family ends, roles and rules naming
     * the person go, and `udb.authn.user.erased.v1` is recorded. The account id
     * stays, deactivated for good, so records that name it remain valid; the
     * username and email are free again. Messages and, with delete_files, uploaded
     * files follow. The response lists what is left. Refused for a service account
     * and for the last active admin of the tenant. Repeating it is safe.
     * </pre>
     */
    public void eraseUser(com.udb.core.authn.services.v1.EraseUserRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EraseUserResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getEraseUserMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Admin-triggered password reset — sends email OTP to complete flow
     * </pre>
     */
    public void adminResetPassword(com.udb.core.authn.services.v1.AdminResetPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetPasswordResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAdminResetPasswordMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Set a SERVICE ACCOUNT's password, as an admin of its tenant. A service account has
     * no mailbox for the reset code AdminResetPassword sends, and ChangePassword needs the
     * current password, so an account whose password was lost could never sign in again.
     * Refused for a person. The account's sessions are revoked, and the change is audited.
     * </pre>
     */
    public void setServiceAccountPassword(com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getSetServiceAccountPasswordMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Give a PERSON a temporary password, as an admin of their tenant, for a
     * deployment that hands passwords over in person instead of by email. In one
     * transaction the password is stored, the account is marked
     * password_change_required, every session and refresh family of the account
     * is revoked, and `udb.authn.user.password.reset_by_admin.v1` is recorded
     * (never the password). No sign-in issues a token until the person calls
     * CompleteRequiredPasswordChange. Refused for a service account.
     * </pre>
     */
    public void adminSetTemporaryPassword(com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAdminSetTemporaryPasswordMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Replace an admin-issued temporary password with the user's own. Needs no
     * token (the account cannot get one yet): the temporary password is the
     * proof. Works only while the account is password_change_required; the new
     * password must satisfy the policy and differ from the temporary one. Issues
     * no token: Login afterwards with the new password.
     * </pre>
     */
    public void completeRequiredPasswordChange(com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getCompleteRequiredPasswordChangeMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── OTP ──────────────────────────────────────────────────────────────────
     * </pre>
     */
    public void sendOTP(com.udb.core.authn.services.v1.SendOTPRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendOTPResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getSendOTPMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void verifyOTP(com.udb.core.authn.services.v1.VerifyOTPRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyOTPResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getVerifyOTPMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void resendOTP(com.udb.core.authn.services.v1.ResendOTPRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResendOTPResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getResendOTPMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── Authentication ───────────────────────────────────────────────────────
     * </pre>
     */
    public void authenticate(com.udb.core.authn.services.v1.AuthnRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AuthnResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAuthenticateMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void login(com.udb.core.authn.services.v1.LoginRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getLoginMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void refreshToken(com.udb.core.authn.services.v1.RefreshTokenRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RefreshTokenResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRefreshTokenMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void logout(com.udb.core.authn.services.v1.LogoutRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LogoutResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getLogoutMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void changePassword(com.udb.core.authn.services.v1.ChangePasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ChangePasswordResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getChangePasswordMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── Token validation (called by gateway + per-service interceptors) ───────
     * </pre>
     */
    public void validateToken(com.udb.core.authn.services.v1.ValidateTokenRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ValidateTokenResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getValidateTokenMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Set or replace the caller's own quick-unlock PIN, after the current password
     * or a fresh second factor. People only. Needs no scope: it is the caller's
     * own account.
     * </pre>
     */
    public void setQuickUnlockPin(com.udb.core.authn.services.v1.SetQuickUnlockPinRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SetQuickUnlockPinResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getSetQuickUnlockPinMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Whether the calling, open session may be unlocked. Never signs anybody in,
     * issues or extends no token, is no second factor and no step-up. Wrong tries
     * are counted in the database; at the tenant's limit the PIN is locked until a
     * new full sign-in or an admin reset.
     * </pre>
     */
    public void verifyQuickUnlockPin(com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getVerifyQuickUnlockPinMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Remove the caller's own quick-unlock PIN.
     * </pre>
     */
    public void removeQuickUnlockPin(com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRemoveQuickUnlockPinMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * A tenant admin clears a person's PIN. The admin never sets or learns one.
     * </pre>
     */
    public void adminResetQuickUnlockPin(com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAdminResetQuickUnlockPinMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Whether a PIN is set and locked: the person's own, or for a tenant admin
     * another person's. Never the hash.
     * </pre>
     */
    public void getQuickUnlockPinStatus(com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetQuickUnlockPinStatusMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── Session management ───────────────────────────────────────────────────
     * </pre>
     */
    public void createSession(com.udb.core.authn.services.v1.CreateSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateSessionResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getCreateSessionMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void refreshSession(com.udb.core.authn.services.v1.RefreshSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RefreshSessionResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRefreshSessionMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void getSession(com.udb.core.authn.services.v1.GetSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetSessionResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetSessionMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void listSessions(com.udb.core.authn.services.v1.ListSessionsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListSessionsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListSessionsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void revokeSession(com.udb.core.authn.services.v1.RevokeSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeSessionResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRevokeSessionMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── CSRF (server-side sessions only) ────────────────────────────────────
     * </pre>
     */
    public void validateCSRF(com.udb.core.authn.services.v1.ValidateCSRFRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ValidateCSRFResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getValidateCSRFMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── MFA enrollment ───────────────────────────────────────────────────────
     * Step 1: initiate enrollment. TOTP returns the secret and QR URI; SMS_OTP
     * sends a code to the user's verified phone and returns verify_otp_id. SMS
     * needs a tenant MFA policy with allow_sms=true.
     * </pre>
     */
    public void enrollMFA(com.udb.core.authn.services.v1.EnrollMFARequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EnrollMFAResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getEnrollMFAMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Step 2: confirm with the first authenticator-app code, or the SMS code plus
     * the verify_otp_id from step 1
     * </pre>
     */
    public void confirmMFAEnrollment(com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getConfirmMFAEnrollmentMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Generate a fresh set of single-use MFA recovery/backup codes (returned once;
     * any prior codes for the user are invalidated).
     * </pre>
     */
    public void generateRecoveryCodes(com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGenerateRecoveryCodesMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Set the per-tenant MFA enforcement policy.
     * </pre>
     */
    public void putMfaPolicy(com.udb.core.authn.services.v1.PutMfaPolicyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PutMfaPolicyResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getPutMfaPolicyMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Read the per-tenant MFA enforcement policy.
     * </pre>
     */
    public void getMfaPolicy(com.udb.core.authn.services.v1.GetMfaPolicyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetMfaPolicyResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetMfaPolicyMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * User-initiated password reset: issues a PASSWORD_RESET OTP (delivered to the
     * account's channel). Public — no bearer required.
     * </pre>
     */
    public void forgotPassword(com.udb.core.authn.services.v1.ForgotPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ForgotPasswordResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getForgotPasswordMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Complete a password reset with the OTP from ForgotPassword (no current
     * password required). Public — the OTP is the proof of control.
     * </pre>
     */
    public void resetPassword(com.udb.core.authn.services.v1.ResetPasswordRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResetPasswordResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getResetPasswordMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * OAuth2-style token introspection for a UDB-issued JWT.
     * </pre>
     */
    public void introspectToken(com.udb.core.authn.services.v1.IntrospectTokenRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.IntrospectTokenResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getIntrospectTokenMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Set the user's phone number and send an SMS verification OTP. Complete with
     * VerifyOTP (the response is verified the same way as email).
     * </pre>
     */
    public void sendPhoneVerification(com.udb.core.authn.services.v1.SendPhoneVerificationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendPhoneVerificationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getSendPhoneVerificationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * JSON Web Key Set for verifying UDB-issued JWTs. Public.
     * </pre>
     */
    public void getJwks(com.udb.core.authn.services.v1.GetJwksRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetJwksResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetJwksMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── WebAuthn / passkeys ─────────────────────────────────────────────────
     * </pre>
     */
    public void startWebAuthnRegistration(com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getStartWebAuthnRegistrationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void finishWebAuthnRegistration(com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getFinishWebAuthnRegistrationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void startWebAuthnAuthentication(com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getStartWebAuthnAuthenticationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void finishWebAuthnAuthentication(com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getFinishWebAuthnAuthenticationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── Device + session revocation lifecycle (Phase 3 / I2.4) ───────────────
     * </pre>
     */
    public void listDevices(com.udb.core.authn.services.v1.ListDevicesRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListDevicesResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListDevicesMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void revokeDevice(com.udb.core.authn.services.v1.RevokeDeviceRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeDeviceResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRevokeDeviceMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void adminRevokeSession(com.udb.core.authn.services.v1.AdminRevokeSessionRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeSessionResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAdminRevokeSessionMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void adminRevokeAllUserSessions(com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAdminRevokeAllUserSessionsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void adminRevokeAllTenantSessions(com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAdminRevokeAllTenantSessionsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void emergencyRevoke(com.udb.core.authn.services.v1.EmergencyRevokeRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EmergencyRevokeResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getEmergencyRevokeMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── MFA challenge + factor lifecycle (Phase 3 / I2.6) ────────────────────
     * </pre>
     */
    public void issueMfaChallenge(com.udb.core.authn.services.v1.IssueMfaChallengeRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.IssueMfaChallengeResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getIssueMfaChallengeMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void verifyMfaChallenge(com.udb.core.authn.services.v1.VerifyMfaChallengeRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyMfaChallengeResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getVerifyMfaChallengeMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void listMfaFactors(com.udb.core.authn.services.v1.ListMfaFactorsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListMfaFactorsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListMfaFactorsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void disableMfaFactor(com.udb.core.authn.services.v1.DisableMfaFactorRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DisableMfaFactorResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getDisableMfaFactorMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void renamePasskey(com.udb.core.authn.services.v1.RenamePasskeyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RenamePasskeyResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRenamePasskeyMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void revokeRecoveryCodes(com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRevokeRecoveryCodesMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void adminResetMfa(com.udb.core.authn.services.v1.AdminResetMfaRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetMfaResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAdminResetMfaMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── WebAuthn enterprise credential lifecycle (Phase 3 / I2.7) ────────────
     * </pre>
     */
    public void listWebAuthnCredentials(com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListWebAuthnCredentialsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void deleteWebAuthnCredential(com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getDeleteWebAuthnCredentialMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── Typed service-account grants + mTLS certificate bindings (UDB-AUTH-003/007) ──
     * Create the single typed grant for a service account: immutable service
     * identity, tenant/project binding, and operator-approved scopes.
     * Admin/owner/wildcard scopes are rejected at write time (fail closed).
     * </pre>
     */
    public void createServiceAccountGrant(com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getCreateServiceAccountGrantMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Read the current typed grant for a service account; NOT_FOUND when the
     * account has no grant (the account then cannot authenticate — fail closed).
     * </pre>
     */
    public void getServiceAccountGrant(com.udb.core.authn.services.v1.GetServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetServiceAccountGrantMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Page through the tenant's typed service-account grants (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    public void listServiceAccountGrants(com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListServiceAccountGrantsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Replace a grant's approved scopes/project atomically, bumping `revision` so
     * dependent credentials and bindings detect staleness. A stale
     * expected_revision fails with FAILED_PRECONDITION (fail closed).
     * </pre>
     */
    public void replaceServiceAccountGrant(com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getReplaceServiceAccountGrantMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Rotate the immutable service identity through an explicit audited CAS.
     * The revision bump invalidates all API keys and certificate bindings
     * reviewed against the prior identity; already-issued service JWTs fail the
     * current-grant identity check immediately.
     * </pre>
     */
    public void rotateServiceAccountIdentity(com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRotateServiceAccountIdentityMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Atomically transfer an ACTIVE service-account grant (its stable
     * service_identity and approved scopes) from one service account to another,
     * under revision CAS. The grant row is re-pointed from `from_user_id` to
     * `to_user_id` in a single transaction, so neither the deployment-wide
     * service_identity unique index nor the per-user unique index is ever
     * violated, and no window exists in which no account owns the identity. The
     * source account is left with no grant (its credentials no longer resolve to
     * the identity); the move is a deterministic inverse of itself. This is the
     * supported recovery path when the currently-bound account's credentials are
     * unavailable, replacing a non-atomic rotate-then-create.
     * </pre>
     */
    public void transferServiceAccountGrant(com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getTransferServiceAccountGrantMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Revoke a service account's grant. The account (and every credential or
     * certificate binding that resolves through the grant) stops authenticating
     * immediately — fail closed, audited.
     * </pre>
     */
    public void revokeServiceAccountGrant(com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRevokeServiceAccountGrantMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Bind an mTLS certificate selector to a service account. The principal is
     * always derived from the account's CURRENT grant at request time (optionally
     * attenuated by scope_subset); an unknown or misbound certificate fails closed.
     * </pre>
     */
    public void createCertificateBinding(com.udb.core.authn.services.v1.CreateCertificateBindingRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateCertificateBindingResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getCreateCertificateBindingMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Page through the tenant's mTLS certificate bindings (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    public void listCertificateBindings(com.udb.core.authn.services.v1.ListCertificateBindingsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListCertificateBindingsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListCertificateBindingsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Revoke a certificate binding. Certificates matching the selector stop
     * authenticating immediately — fail closed, audited.
     * </pre>
     */
    public void revokeCertificateBinding(com.udb.core.authn.services.v1.RevokeCertificateBindingRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeCertificateBindingResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRevokeCertificateBindingMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── Cross-tenant service tokens (service-account tenant memberships) ──
     * Approve a service account that lives in another (home) tenant to act in
     * the target tenant. The caller must administer the target tenant: an admin
     * of target_tenant_id itself, of its DIRECT parent tenant, or a platform
     * admin (a home-tenant admin alone cannot). An approval from the parent
     * tenant or a platform admin may only name scopes the service account's
     * ACTIVE home grant holds. The account must be an ACTIVE service account of
     * home_tenant_id with an ACTIVE typed grant. Scopes go through the service-scope validator; expires_at is
     * required and at most one year away. Written with its audit event in one
     * transaction, in both tenants' audit trails.
     * </pre>
     */
    public void createServiceAccountTenantMembership(com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getCreateServiceAccountTenantMembershipMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Page through the memberships approved in the target tenant, newest
     * first. Same callers as CreateServiceAccountTenantMembership.
     * </pre>
     */
    public void listServiceAccountTenantMemberships(com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListServiceAccountTenantMembershipsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Revoke a membership of the target tenant (same callers as
     * CreateServiceAccountTenantMembership). Every token already minted
     * from it stops validating immediately (fail closed, audited in both
     * tenants).
     * </pre>
     */
    public void revokeServiceAccountTenantMembership(com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRevokeServiceAccountTenantMembershipMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Exchange a service account's HOME bearer for a short-lived access token
     * in a tenant that approved it (ServiceAccountTenantMembership). Service
     * accounts only, and never with a token minted by this RPC. The token's
     * subject is the service account, its tenant/project are the target, its
     * scopes are requested_scopes within the membership's approved scopes (all
     * of them when empty), its service identity is the home grant's, and it
     * carries `home_tenant_id` and the membership pin. Lifetime: at most 15
     * minutes and never past the membership's expiry; no refresh token, no
     * session. Every use re-checks the membership (ACTIVE, same revision), the
     * home grant and the account. No, expired or revoked membership: one
     * uniform PERMISSION_DENIED.
     * The tenants a service account can reach: its own ACTIVE, unexpired memberships,
     * whose home is the caller's tenant. Called with the same home service bearer and
     * scope as ExchangeServiceTokenForTenant, so a service can learn where to exchange.
     * </pre>
     */
    public void listOwnTenantMemberships(com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListOwnTenantMembershipsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void exchangeServiceTokenForTenant(com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getExchangeServiceTokenForTenantMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Delegated job tokens (RFC 8693-style token exchange): a service exchanges
     * a user's current access token for a token a durable async job uses to act
     * for that user. The caller is a service account's own bearer whose ACTIVE
     * grant holds udb:token:delegate, in the SAME tenant as the user's token.
     * The user's token must be a valid, unexpired, unrevoked USER access token
     * (not a service, membership or delegated token). The minted token's
     * subject, tenant and project are the user's; its RFC 8693 `act` claim
     * names the service; it carries the requested purpose (signed, so the
     * purpose counts as verified), the job_id and `delegated: true`; its scopes
     * are those both the user's token and the service's grant allow (never
     * udb:token:delegate). Lifetime: ttl_seconds, at most
     * UDB_DELEGATED_TOKEN_MAX_TTL (24 hours by default); no refresh token, never
     * exchanged again. Every use re-checks that the user is active and not
     * revoked, that the jti is not revoked, and that the service still holds an
     * ACTIVE grant with udb:token:delegate. Every mint and use is audited
     * (udb.authn.token.delegated.v1, udb.authn.token.delegated.used.v1).
     * </pre>
     */
    public void exchangeTokenForJob(com.udb.core.authn.services.v1.ExchangeTokenForJobRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ExchangeTokenForJobResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getExchangeTokenForJobMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Replace the tenant's sign-in policy: whether passwords are required, the
     * channels sign-in codes may go over, the magic-link page and the step-up
     * rules. Only an administrator of that tenant (or a cross-tenant admin).
     * </pre>
     */
    public void putTenantAuthPolicy(com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getPutTenantAuthPolicyMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Read the tenant's sign-in policy (the defaults when none was written).
     * </pre>
     */
    public void getTenantAuthPolicy(com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetTenantAuthPolicyMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Send a one-time sign-in code (or, for EMAIL, a magic link) to a phone or
     * email address of the tenant. Public. The answer is the same whether or not
     * the address belongs to an account and whether or not the tenant enabled
     * the channel; only a real, enabled account is sent anything.
     * </pre>
     */
    public void sendLoginOtp(com.udb.core.authn.services.v1.SendLoginOtpRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendLoginOtpResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getSendLoginOtpMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Sign in with the code from SendLoginOtp (or the otp_id + code of a magic
     * link). Public. Returns the same credentials as Login: access token,
     * rotating refresh token, session and CSRF token.
     * </pre>
     */
    public void loginWithOtp(com.udb.core.authn.services.v1.LoginWithOtpRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginWithOtpResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getLoginWithOtpMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── 0.6.6 OIDC sign-in RPCs [OIDC] ──
     * "Sign in with Google / Microsoft / any OpenID provider" through a tenant
     * IdentityProvider (kind OIDC). Browser flow: StartOidcLogin returns the
     * provider's authorization URL (authorization code + PKCE S256 + nonce,
     * state stored server-side for 10 minutes, single use); the provider
     * redirects to an allowlisted redirect_uri with code + state, and
     * FinishOidcLogin exchanges the code, verifies the ID token and returns the
     * same credentials as Login. Native apps that already hold an ID token call
     * LoginWithOidcIdToken. Users resolve exactly like ResolveExternalIdentity:
     * an existing link, the provider's account-linking policy, or JIT
     * provisioning under its jit_policy.
     * </pre>
     */
    public void startOidcLogin(com.udb.core.authn.services.v1.StartOidcLoginRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartOidcLoginResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getStartOidcLoginMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void finishOidcLogin(com.udb.core.authn.services.v1.FinishOidcLoginRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishOidcLoginResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getFinishOidcLoginMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void loginWithOidcIdToken(com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getLoginWithOidcIdTokenMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * ── 0.6.6 invitations RPCs [INVITATIONS] ──
     * Invite a person into the caller's tenant with a set of roles. The
     * invitee proves the invitation's channel on acceptance: an SMS or email
     * code sent to `address`, a sign-in with the tenant identity provider
     * (OIDC), or a new passkey (PASSKEY). SMS/EMAIL invitations are sent at
     * once (event `authn.invitation`, link from the tenant auth policy's
     * magic_link_base_url); the accept token is returned once and only its hash
     * is stored. Reserved platform roles are refused; organization_owner needs a
     * caller who holds it, or a cross-tenant admin.
     * </pre>
     */
    public void createInvitation(com.udb.core.authn.services.v1.CreateInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateInvitationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getCreateInvitationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Page through the caller's tenant's invitations, newest first, optionally
     * by status.
     * </pre>
     */
    public void listInvitations(com.udb.core.authn.services.v1.ListInvitationsRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListInvitationsResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListInvitationsMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Revoke a PENDING invitation of the caller's tenant: its link stops
     * working at once and the account acceptance had started for (if any) is
     * deleted. Already accepted, revoked or expired: revoked=false, nothing
     * changes.
     * </pre>
     */
    public void revokeInvitation(com.udb.core.authn.services.v1.RevokeInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeInvitationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRevokeInvitationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Send a PENDING SMS/EMAIL invitation again with a NEW accept token (the
     * previous link stops working). At most 5 messages per invitation, at least
     * 60 seconds apart (RESOURCE_EXHAUSTED with a retry delay otherwise).
     * </pre>
     */
    public void resendInvitation(com.udb.core.authn.services.v1.ResendInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResendInvitationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getResendInvitationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * What an invitee sees before accepting: tenant name, channel, roles,
     * expiry and the masked address. Public. An unknown, expired, revoked or
     * accepted invitation, or a wrong token, is one identical refusal.
     * </pre>
     */
    public void getInvitation(com.udb.core.authn.services.v1.GetInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetInvitationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetInvitationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Begin accepting an invitation. Public. SMS/EMAIL: sends a one-time code
     * to the invitation address (OTP cooldown applies). PASSKEY: returns
     * WebAuthn registration options. OIDC: returns the identity provider's
     * authorization URL. Same refusal as GetInvitation for an unusable
     * invitation.
     * </pre>
     */
    public void startInvitationAcceptance(com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getStartInvitationAcceptanceMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Accept an invitation with the channel proof. Public. Creates the ACTIVE
     * account in the invitation's tenant and project with the proven channel
     * verified (phone, email, linked identity or passkey), binds the invited
     * roles, marks the invitation ACCEPTED and signs the account in: the same
     * credentials as Login. An unusable invitation is the same refusal as
     * GetInvitation; a taken username is ALREADY_EXISTS on `username`.
     * </pre>
     */
    public void acceptInvitation(com.udb.core.authn.services.v1.AcceptInvitationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AcceptInvitationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getAcceptInvitationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Check a step-up token before a protected action. A resource server sends
     * the token the user got from VerifyMfaChallenge and the action it is about
     * to perform; the answer says whether the tenant's step-up rule for that
     * action is met: same action, an allowed second factor, proven recently
     * enough, by the calling user, in a session that is still live.
     * </pre>
     */
    public void checkStepUp(com.udb.core.authn.services.v1.CheckStepUpRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CheckStepUpResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getCheckStepUpMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Start signing in a device that has no browser or keyboard (OAuth 2.0 device
     * authorization grant, RFC 8628). Returns a secret device_code to poll with and
     * a short user_code to show. Both stop working after 10 minutes. Refused unless
     * the tenant's sign-in policy sets device_sign_in_enabled.
     * </pre>
     */
    public void startDeviceAuthorization(com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getStartDeviceAuthorizationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Look up a user_code before deciding: which client and device asks, and from
     * where. The caller must be a signed-in person of the same tenant; any other code
     * is NOT_FOUND.
     * </pre>
     */
    public void getDeviceAuthorization(com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetDeviceAuthorizationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Approve a device sign-in as the calling person. The device then gets one
     * ordinary session of that person. An account or tenant that needs a second
     * factor must have signed in with two factors or send a step-up token.
     * </pre>
     */
    public void approveDeviceAuthorization(com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getApproveDeviceAuthorizationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * Deny a device sign-in. The device's next poll answers ACCESS_DENIED.
     * </pre>
     */
    public void denyDeviceAuthorization(com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getDenyDeviceAuthorizationMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     * <pre>
     * The device asks whether it was approved, no faster than interval_seconds.
     * Pending, too fast, denied and expired are answers in `status`, not errors.
     * APPROVED is answered once and carries the session; after that the device_code
     * is refused like an unknown one.
     * </pre>
     */
    public void pollDeviceAuthorization(com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest request,
        io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getPollDeviceAuthorizationMethod(), getCallOptions()), request, responseObserver);
    }
  }

  /**
   * A stub to allow clients to do synchronous rpc calls to service AuthnService.
   * <pre>
   * ---------------------------------------------------------------------------
   * AuthnService — native and hybrid authentication for UDB-backed projects.
   * HTTP prefix: /v1/auth
   * URL conventions (Rule 07): snake_case paths, :&lt;verb&gt; custom method suffix, kebab-case query params.
   * Auth method routing is policy-driven. Typical deployments use server-side
   * sessions for browser clients, JWT for APIs/desktop/mobile clients, API keys
   * for service integrations, and external OIDC/SAML/JWT proofs for hybrid auth.
   * ---------------------------------------------------------------------------
   * </pre>
   */
  public static final class AuthnServiceBlockingV2Stub
      extends io.grpc.stub.AbstractBlockingStub<AuthnServiceBlockingV2Stub> {
    private AuthnServiceBlockingV2Stub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected AuthnServiceBlockingV2Stub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new AuthnServiceBlockingV2Stub(channel, callOptions);
    }

    /**
     * <pre>
     * ── User management (admin-only) ─────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateUserResponse createUser(com.udb.core.authn.services.v1.CreateUserRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getCreateUserMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.GetUserResponse getUser(com.udb.core.authn.services.v1.GetUserRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetUserMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ListUsersResponse listUsers(com.udb.core.authn.services.v1.ListUsersRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListUsersMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.UpdateUserResponse updateUser(com.udb.core.authn.services.v1.UpdateUserRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getUpdateUserMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ChangeUserStatusResponse changeUserStatus(com.udb.core.authn.services.v1.ChangeUserStatusRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getChangeUserStatusMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Erase a PERSON's account, as an admin of their tenant. In one transaction
     * the username, email, phone, name, attributes and credentials are replaced
     * or removed, every session and refresh family ends, roles and rules naming
     * the person go, and `udb.authn.user.erased.v1` is recorded. The account id
     * stays, deactivated for good, so records that name it remain valid; the
     * username and email are free again. Messages and, with delete_files, uploaded
     * files follow. The response lists what is left. Refused for a service account
     * and for the last active admin of the tenant. Repeating it is safe.
     * </pre>
     */
    public com.udb.core.authn.services.v1.EraseUserResponse eraseUser(com.udb.core.authn.services.v1.EraseUserRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getEraseUserMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Admin-triggered password reset — sends email OTP to complete flow
     * </pre>
     */
    public com.udb.core.authn.services.v1.AdminResetPasswordResponse adminResetPassword(com.udb.core.authn.services.v1.AdminResetPasswordRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAdminResetPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Set a SERVICE ACCOUNT's password, as an admin of its tenant. A service account has
     * no mailbox for the reset code AdminResetPassword sends, and ChangePassword needs the
     * current password, so an account whose password was lost could never sign in again.
     * Refused for a person. The account's sessions are revoked, and the change is audited.
     * </pre>
     */
    public com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse setServiceAccountPassword(com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getSetServiceAccountPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Give a PERSON a temporary password, as an admin of their tenant, for a
     * deployment that hands passwords over in person instead of by email. In one
     * transaction the password is stored, the account is marked
     * password_change_required, every session and refresh family of the account
     * is revoked, and `udb.authn.user.password.reset_by_admin.v1` is recorded
     * (never the password). No sign-in issues a token until the person calls
     * CompleteRequiredPasswordChange. Refused for a service account.
     * </pre>
     */
    public com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse adminSetTemporaryPassword(com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAdminSetTemporaryPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Replace an admin-issued temporary password with the user's own. Needs no
     * token (the account cannot get one yet): the temporary password is the
     * proof. Works only while the account is password_change_required; the new
     * password must satisfy the policy and differ from the temporary one. Issues
     * no token: Login afterwards with the new password.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse completeRequiredPasswordChange(com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getCompleteRequiredPasswordChangeMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── OTP ──────────────────────────────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.SendOTPResponse sendOTP(com.udb.core.authn.services.v1.SendOTPRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getSendOTPMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.VerifyOTPResponse verifyOTP(com.udb.core.authn.services.v1.VerifyOTPRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getVerifyOTPMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ResendOTPResponse resendOTP(com.udb.core.authn.services.v1.ResendOTPRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getResendOTPMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Authentication ───────────────────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.AuthnResponse authenticate(com.udb.core.authn.services.v1.AuthnRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAuthenticateMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.LoginResponse login(com.udb.core.authn.services.v1.LoginRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getLoginMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RefreshTokenResponse refreshToken(com.udb.core.authn.services.v1.RefreshTokenRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRefreshTokenMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.LogoutResponse logout(com.udb.core.authn.services.v1.LogoutRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getLogoutMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ChangePasswordResponse changePassword(com.udb.core.authn.services.v1.ChangePasswordRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getChangePasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Token validation (called by gateway + per-service interceptors) ───────
     * </pre>
     */
    public com.udb.core.authn.services.v1.ValidateTokenResponse validateToken(com.udb.core.authn.services.v1.ValidateTokenRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getValidateTokenMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Set or replace the caller's own quick-unlock PIN, after the current password
     * or a fresh second factor. People only. Needs no scope: it is the caller's
     * own account.
     * </pre>
     */
    public com.udb.core.authn.services.v1.SetQuickUnlockPinResponse setQuickUnlockPin(com.udb.core.authn.services.v1.SetQuickUnlockPinRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getSetQuickUnlockPinMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Whether the calling, open session may be unlocked. Never signs anybody in,
     * issues or extends no token, is no second factor and no step-up. Wrong tries
     * are counted in the database; at the tenant's limit the PIN is locked until a
     * new full sign-in or an admin reset.
     * </pre>
     */
    public com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse verifyQuickUnlockPin(com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getVerifyQuickUnlockPinMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Remove the caller's own quick-unlock PIN.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse removeQuickUnlockPin(com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRemoveQuickUnlockPinMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * A tenant admin clears a person's PIN. The admin never sets or learns one.
     * </pre>
     */
    public com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse adminResetQuickUnlockPin(com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAdminResetQuickUnlockPinMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Whether a PIN is set and locked: the person's own, or for a tenant admin
     * another person's. Never the hash.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse getQuickUnlockPinStatus(com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetQuickUnlockPinStatusMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Session management ───────────────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateSessionResponse createSession(com.udb.core.authn.services.v1.CreateSessionRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getCreateSessionMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RefreshSessionResponse refreshSession(com.udb.core.authn.services.v1.RefreshSessionRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRefreshSessionMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.GetSessionResponse getSession(com.udb.core.authn.services.v1.GetSessionRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetSessionMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ListSessionsResponse listSessions(com.udb.core.authn.services.v1.ListSessionsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListSessionsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RevokeSessionResponse revokeSession(com.udb.core.authn.services.v1.RevokeSessionRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRevokeSessionMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── CSRF (server-side sessions only) ────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.ValidateCSRFResponse validateCSRF(com.udb.core.authn.services.v1.ValidateCSRFRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getValidateCSRFMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── MFA enrollment ───────────────────────────────────────────────────────
     * Step 1: initiate enrollment. TOTP returns the secret and QR URI; SMS_OTP
     * sends a code to the user's verified phone and returns verify_otp_id. SMS
     * needs a tenant MFA policy with allow_sms=true.
     * </pre>
     */
    public com.udb.core.authn.services.v1.EnrollMFAResponse enrollMFA(com.udb.core.authn.services.v1.EnrollMFARequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getEnrollMFAMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Step 2: confirm with the first authenticator-app code, or the SMS code plus
     * the verify_otp_id from step 1
     * </pre>
     */
    public com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse confirmMFAEnrollment(com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getConfirmMFAEnrollmentMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Generate a fresh set of single-use MFA recovery/backup codes (returned once;
     * any prior codes for the user are invalidated).
     * </pre>
     */
    public com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse generateRecoveryCodes(com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGenerateRecoveryCodesMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Set the per-tenant MFA enforcement policy.
     * </pre>
     */
    public com.udb.core.authn.services.v1.PutMfaPolicyResponse putMfaPolicy(com.udb.core.authn.services.v1.PutMfaPolicyRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getPutMfaPolicyMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Read the per-tenant MFA enforcement policy.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetMfaPolicyResponse getMfaPolicy(com.udb.core.authn.services.v1.GetMfaPolicyRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetMfaPolicyMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * User-initiated password reset: issues a PASSWORD_RESET OTP (delivered to the
     * account's channel). Public — no bearer required.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ForgotPasswordResponse forgotPassword(com.udb.core.authn.services.v1.ForgotPasswordRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getForgotPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Complete a password reset with the OTP from ForgotPassword (no current
     * password required). Public — the OTP is the proof of control.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ResetPasswordResponse resetPassword(com.udb.core.authn.services.v1.ResetPasswordRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getResetPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * OAuth2-style token introspection for a UDB-issued JWT.
     * </pre>
     */
    public com.udb.core.authn.services.v1.IntrospectTokenResponse introspectToken(com.udb.core.authn.services.v1.IntrospectTokenRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getIntrospectTokenMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Set the user's phone number and send an SMS verification OTP. Complete with
     * VerifyOTP (the response is verified the same way as email).
     * </pre>
     */
    public com.udb.core.authn.services.v1.SendPhoneVerificationResponse sendPhoneVerification(com.udb.core.authn.services.v1.SendPhoneVerificationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getSendPhoneVerificationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * JSON Web Key Set for verifying UDB-issued JWTs. Public.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetJwksResponse getJwks(com.udb.core.authn.services.v1.GetJwksRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetJwksMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── WebAuthn / passkeys ─────────────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse startWebAuthnRegistration(com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getStartWebAuthnRegistrationMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse finishWebAuthnRegistration(com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getFinishWebAuthnRegistrationMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse startWebAuthnAuthentication(com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getStartWebAuthnAuthenticationMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse finishWebAuthnAuthentication(com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getFinishWebAuthnAuthenticationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Device + session revocation lifecycle (Phase 3 / I2.4) ───────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListDevicesResponse listDevices(com.udb.core.authn.services.v1.ListDevicesRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListDevicesMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RevokeDeviceResponse revokeDevice(com.udb.core.authn.services.v1.RevokeDeviceRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRevokeDeviceMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.AdminRevokeSessionResponse adminRevokeSession(com.udb.core.authn.services.v1.AdminRevokeSessionRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAdminRevokeSessionMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse adminRevokeAllUserSessions(com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAdminRevokeAllUserSessionsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse adminRevokeAllTenantSessions(com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAdminRevokeAllTenantSessionsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.EmergencyRevokeResponse emergencyRevoke(com.udb.core.authn.services.v1.EmergencyRevokeRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getEmergencyRevokeMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── MFA challenge + factor lifecycle (Phase 3 / I2.6) ────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.IssueMfaChallengeResponse issueMfaChallenge(com.udb.core.authn.services.v1.IssueMfaChallengeRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getIssueMfaChallengeMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.VerifyMfaChallengeResponse verifyMfaChallenge(com.udb.core.authn.services.v1.VerifyMfaChallengeRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getVerifyMfaChallengeMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ListMfaFactorsResponse listMfaFactors(com.udb.core.authn.services.v1.ListMfaFactorsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListMfaFactorsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.DisableMfaFactorResponse disableMfaFactor(com.udb.core.authn.services.v1.DisableMfaFactorRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getDisableMfaFactorMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RenamePasskeyResponse renamePasskey(com.udb.core.authn.services.v1.RenamePasskeyRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRenamePasskeyMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse revokeRecoveryCodes(com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRevokeRecoveryCodesMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.AdminResetMfaResponse adminResetMfa(com.udb.core.authn.services.v1.AdminResetMfaRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAdminResetMfaMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── WebAuthn enterprise credential lifecycle (Phase 3 / I2.7) ────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse listWebAuthnCredentials(com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListWebAuthnCredentialsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse deleteWebAuthnCredential(com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getDeleteWebAuthnCredentialMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Typed service-account grants + mTLS certificate bindings (UDB-AUTH-003/007) ──
     * Create the single typed grant for a service account: immutable service
     * identity, tenant/project binding, and operator-approved scopes.
     * Admin/owner/wildcard scopes are rejected at write time (fail closed).
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse createServiceAccountGrant(com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getCreateServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Read the current typed grant for a service account; NOT_FOUND when the
     * account has no grant (the account then cannot authenticate — fail closed).
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetServiceAccountGrantResponse getServiceAccountGrant(com.udb.core.authn.services.v1.GetServiceAccountGrantRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Page through the tenant's typed service-account grants (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse listServiceAccountGrants(com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListServiceAccountGrantsMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Replace a grant's approved scopes/project atomically, bumping `revision` so
     * dependent credentials and bindings detect staleness. A stale
     * expected_revision fails with FAILED_PRECONDITION (fail closed).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse replaceServiceAccountGrant(com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getReplaceServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Rotate the immutable service identity through an explicit audited CAS.
     * The revision bump invalidates all API keys and certificate bindings
     * reviewed against the prior identity; already-issued service JWTs fail the
     * current-grant identity check immediately.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse rotateServiceAccountIdentity(com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRotateServiceAccountIdentityMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Atomically transfer an ACTIVE service-account grant (its stable
     * service_identity and approved scopes) from one service account to another,
     * under revision CAS. The grant row is re-pointed from `from_user_id` to
     * `to_user_id` in a single transaction, so neither the deployment-wide
     * service_identity unique index nor the per-user unique index is ever
     * violated, and no window exists in which no account owns the identity. The
     * source account is left with no grant (its credentials no longer resolve to
     * the identity); the move is a deterministic inverse of itself. This is the
     * supported recovery path when the currently-bound account's credentials are
     * unavailable, replacing a non-atomic rotate-then-create.
     * </pre>
     */
    public com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse transferServiceAccountGrant(com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getTransferServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Revoke a service account's grant. The account (and every credential or
     * certificate binding that resolves through the grant) stops authenticating
     * immediately — fail closed, audited.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse revokeServiceAccountGrant(com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRevokeServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Bind an mTLS certificate selector to a service account. The principal is
     * always derived from the account's CURRENT grant at request time (optionally
     * attenuated by scope_subset); an unknown or misbound certificate fails closed.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateCertificateBindingResponse createCertificateBinding(com.udb.core.authn.services.v1.CreateCertificateBindingRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getCreateCertificateBindingMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Page through the tenant's mTLS certificate bindings (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListCertificateBindingsResponse listCertificateBindings(com.udb.core.authn.services.v1.ListCertificateBindingsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListCertificateBindingsMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Revoke a certificate binding. Certificates matching the selector stop
     * authenticating immediately — fail closed, audited.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RevokeCertificateBindingResponse revokeCertificateBinding(com.udb.core.authn.services.v1.RevokeCertificateBindingRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRevokeCertificateBindingMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Cross-tenant service tokens (service-account tenant memberships) ──
     * Approve a service account that lives in another (home) tenant to act in
     * the target tenant. The caller must administer the target tenant: an admin
     * of target_tenant_id itself, of its DIRECT parent tenant, or a platform
     * admin (a home-tenant admin alone cannot). An approval from the parent
     * tenant or a platform admin may only name scopes the service account's
     * ACTIVE home grant holds. The account must be an ACTIVE service account of
     * home_tenant_id with an ACTIVE typed grant. Scopes go through the service-scope validator; expires_at is
     * required and at most one year away. Written with its audit event in one
     * transaction, in both tenants' audit trails.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse createServiceAccountTenantMembership(com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getCreateServiceAccountTenantMembershipMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Page through the memberships approved in the target tenant, newest
     * first. Same callers as CreateServiceAccountTenantMembership.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse listServiceAccountTenantMemberships(com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListServiceAccountTenantMembershipsMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Revoke a membership of the target tenant (same callers as
     * CreateServiceAccountTenantMembership). Every token already minted
     * from it stops validating immediately (fail closed, audited in both
     * tenants).
     * </pre>
     */
    public com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse revokeServiceAccountTenantMembership(com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRevokeServiceAccountTenantMembershipMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Exchange a service account's HOME bearer for a short-lived access token
     * in a tenant that approved it (ServiceAccountTenantMembership). Service
     * accounts only, and never with a token minted by this RPC. The token's
     * subject is the service account, its tenant/project are the target, its
     * scopes are requested_scopes within the membership's approved scopes (all
     * of them when empty), its service identity is the home grant's, and it
     * carries `home_tenant_id` and the membership pin. Lifetime: at most 15
     * minutes and never past the membership's expiry; no refresh token, no
     * session. Every use re-checks the membership (ACTIVE, same revision), the
     * home grant and the account. No, expired or revoked membership: one
     * uniform PERMISSION_DENIED.
     * The tenants a service account can reach: its own ACTIVE, unexpired memberships,
     * whose home is the caller's tenant. Called with the same home service bearer and
     * scope as ExchangeServiceTokenForTenant, so a service can learn where to exchange.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse listOwnTenantMemberships(com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListOwnTenantMembershipsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse exchangeServiceTokenForTenant(com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getExchangeServiceTokenForTenantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Delegated job tokens (RFC 8693-style token exchange): a service exchanges
     * a user's current access token for a token a durable async job uses to act
     * for that user. The caller is a service account's own bearer whose ACTIVE
     * grant holds udb:token:delegate, in the SAME tenant as the user's token.
     * The user's token must be a valid, unexpired, unrevoked USER access token
     * (not a service, membership or delegated token). The minted token's
     * subject, tenant and project are the user's; its RFC 8693 `act` claim
     * names the service; it carries the requested purpose (signed, so the
     * purpose counts as verified), the job_id and `delegated: true`; its scopes
     * are those both the user's token and the service's grant allow (never
     * udb:token:delegate). Lifetime: ttl_seconds, at most
     * UDB_DELEGATED_TOKEN_MAX_TTL (24 hours by default); no refresh token, never
     * exchanged again. Every use re-checks that the user is active and not
     * revoked, that the jti is not revoked, and that the service still holds an
     * ACTIVE grant with udb:token:delegate. Every mint and use is audited
     * (udb.authn.token.delegated.v1, udb.authn.token.delegated.used.v1).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ExchangeTokenForJobResponse exchangeTokenForJob(com.udb.core.authn.services.v1.ExchangeTokenForJobRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getExchangeTokenForJobMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Replace the tenant's sign-in policy: whether passwords are required, the
     * channels sign-in codes may go over, the magic-link page and the step-up
     * rules. Only an administrator of that tenant (or a cross-tenant admin).
     * </pre>
     */
    public com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse putTenantAuthPolicy(com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getPutTenantAuthPolicyMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Read the tenant's sign-in policy (the defaults when none was written).
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse getTenantAuthPolicy(com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetTenantAuthPolicyMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Send a one-time sign-in code (or, for EMAIL, a magic link) to a phone or
     * email address of the tenant. Public. The answer is the same whether or not
     * the address belongs to an account and whether or not the tenant enabled
     * the channel; only a real, enabled account is sent anything.
     * </pre>
     */
    public com.udb.core.authn.services.v1.SendLoginOtpResponse sendLoginOtp(com.udb.core.authn.services.v1.SendLoginOtpRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getSendLoginOtpMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Sign in with the code from SendLoginOtp (or the otp_id + code of a magic
     * link). Public. Returns the same credentials as Login: access token,
     * rotating refresh token, session and CSRF token.
     * </pre>
     */
    public com.udb.core.authn.services.v1.LoginWithOtpResponse loginWithOtp(com.udb.core.authn.services.v1.LoginWithOtpRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getLoginWithOtpMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── 0.6.6 OIDC sign-in RPCs [OIDC] ──
     * "Sign in with Google / Microsoft / any OpenID provider" through a tenant
     * IdentityProvider (kind OIDC). Browser flow: StartOidcLogin returns the
     * provider's authorization URL (authorization code + PKCE S256 + nonce,
     * state stored server-side for 10 minutes, single use); the provider
     * redirects to an allowlisted redirect_uri with code + state, and
     * FinishOidcLogin exchanges the code, verifies the ID token and returns the
     * same credentials as Login. Native apps that already hold an ID token call
     * LoginWithOidcIdToken. Users resolve exactly like ResolveExternalIdentity:
     * an existing link, the provider's account-linking policy, or JIT
     * provisioning under its jit_policy.
     * </pre>
     */
    public com.udb.core.authn.services.v1.StartOidcLoginResponse startOidcLogin(com.udb.core.authn.services.v1.StartOidcLoginRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getStartOidcLoginMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.FinishOidcLoginResponse finishOidcLogin(com.udb.core.authn.services.v1.FinishOidcLoginRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getFinishOidcLoginMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse loginWithOidcIdToken(com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getLoginWithOidcIdTokenMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── 0.6.6 invitations RPCs [INVITATIONS] ──
     * Invite a person into the caller's tenant with a set of roles. The
     * invitee proves the invitation's channel on acceptance: an SMS or email
     * code sent to `address`, a sign-in with the tenant identity provider
     * (OIDC), or a new passkey (PASSKEY). SMS/EMAIL invitations are sent at
     * once (event `authn.invitation`, link from the tenant auth policy's
     * magic_link_base_url); the accept token is returned once and only its hash
     * is stored. Reserved platform roles are refused; organization_owner needs a
     * caller who holds it, or a cross-tenant admin.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateInvitationResponse createInvitation(com.udb.core.authn.services.v1.CreateInvitationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getCreateInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Page through the caller's tenant's invitations, newest first, optionally
     * by status.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListInvitationsResponse listInvitations(com.udb.core.authn.services.v1.ListInvitationsRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getListInvitationsMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Revoke a PENDING invitation of the caller's tenant: its link stops
     * working at once and the account acceptance had started for (if any) is
     * deleted. Already accepted, revoked or expired: revoked=false, nothing
     * changes.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RevokeInvitationResponse revokeInvitation(com.udb.core.authn.services.v1.RevokeInvitationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getRevokeInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Send a PENDING SMS/EMAIL invitation again with a NEW accept token (the
     * previous link stops working). At most 5 messages per invitation, at least
     * 60 seconds apart (RESOURCE_EXHAUSTED with a retry delay otherwise).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ResendInvitationResponse resendInvitation(com.udb.core.authn.services.v1.ResendInvitationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getResendInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * What an invitee sees before accepting: tenant name, channel, roles,
     * expiry and the masked address. Public. An unknown, expired, revoked or
     * accepted invitation, or a wrong token, is one identical refusal.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetInvitationResponse getInvitation(com.udb.core.authn.services.v1.GetInvitationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Begin accepting an invitation. Public. SMS/EMAIL: sends a one-time code
     * to the invitation address (OTP cooldown applies). PASSKEY: returns
     * WebAuthn registration options. OIDC: returns the identity provider's
     * authorization URL. Same refusal as GetInvitation for an unusable
     * invitation.
     * </pre>
     */
    public com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse startInvitationAcceptance(com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getStartInvitationAcceptanceMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Accept an invitation with the channel proof. Public. Creates the ACTIVE
     * account in the invitation's tenant and project with the proven channel
     * verified (phone, email, linked identity or passkey), binds the invited
     * roles, marks the invitation ACCEPTED and signs the account in: the same
     * credentials as Login. An unusable invitation is the same refusal as
     * GetInvitation; a taken username is ALREADY_EXISTS on `username`.
     * </pre>
     */
    public com.udb.core.authn.services.v1.AcceptInvitationResponse acceptInvitation(com.udb.core.authn.services.v1.AcceptInvitationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getAcceptInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Check a step-up token before a protected action. A resource server sends
     * the token the user got from VerifyMfaChallenge and the action it is about
     * to perform; the answer says whether the tenant's step-up rule for that
     * action is met: same action, an allowed second factor, proven recently
     * enough, by the calling user, in a session that is still live.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CheckStepUpResponse checkStepUp(com.udb.core.authn.services.v1.CheckStepUpRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getCheckStepUpMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Start signing in a device that has no browser or keyboard (OAuth 2.0 device
     * authorization grant, RFC 8628). Returns a secret device_code to poll with and
     * a short user_code to show. Both stop working after 10 minutes. Refused unless
     * the tenant's sign-in policy sets device_sign_in_enabled.
     * </pre>
     */
    public com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse startDeviceAuthorization(com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getStartDeviceAuthorizationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Look up a user_code before deciding: which client and device asks, and from
     * where. The caller must be a signed-in person of the same tenant; any other code
     * is NOT_FOUND.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse getDeviceAuthorization(com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getGetDeviceAuthorizationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Approve a device sign-in as the calling person. The device then gets one
     * ordinary session of that person. An account or tenant that needs a second
     * factor must have signed in with two factors or send a step-up token.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse approveDeviceAuthorization(com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getApproveDeviceAuthorizationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Deny a device sign-in. The device's next poll answers ACCESS_DENIED.
     * </pre>
     */
    public com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse denyDeviceAuthorization(com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getDenyDeviceAuthorizationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * The device asks whether it was approved, no faster than interval_seconds.
     * Pending, too fast, denied and expired are answers in `status`, not errors.
     * APPROVED is answered once and carries the session; after that the device_code
     * is refused like an unknown one.
     * </pre>
     */
    public com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse pollDeviceAuthorization(com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest request) throws io.grpc.StatusException {
      return io.grpc.stub.ClientCalls.blockingV2UnaryCall(
          getChannel(), getPollDeviceAuthorizationMethod(), getCallOptions(), request);
    }
  }

  /**
   * A stub to allow clients to do limited synchronous rpc calls to service AuthnService.
   * <pre>
   * ---------------------------------------------------------------------------
   * AuthnService — native and hybrid authentication for UDB-backed projects.
   * HTTP prefix: /v1/auth
   * URL conventions (Rule 07): snake_case paths, :&lt;verb&gt; custom method suffix, kebab-case query params.
   * Auth method routing is policy-driven. Typical deployments use server-side
   * sessions for browser clients, JWT for APIs/desktop/mobile clients, API keys
   * for service integrations, and external OIDC/SAML/JWT proofs for hybrid auth.
   * ---------------------------------------------------------------------------
   * </pre>
   */
  public static final class AuthnServiceBlockingStub
      extends io.grpc.stub.AbstractBlockingStub<AuthnServiceBlockingStub> {
    private AuthnServiceBlockingStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected AuthnServiceBlockingStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new AuthnServiceBlockingStub(channel, callOptions);
    }

    /**
     * <pre>
     * ── User management (admin-only) ─────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateUserResponse createUser(com.udb.core.authn.services.v1.CreateUserRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getCreateUserMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.GetUserResponse getUser(com.udb.core.authn.services.v1.GetUserRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetUserMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ListUsersResponse listUsers(com.udb.core.authn.services.v1.ListUsersRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListUsersMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.UpdateUserResponse updateUser(com.udb.core.authn.services.v1.UpdateUserRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getUpdateUserMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ChangeUserStatusResponse changeUserStatus(com.udb.core.authn.services.v1.ChangeUserStatusRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getChangeUserStatusMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Erase a PERSON's account, as an admin of their tenant. In one transaction
     * the username, email, phone, name, attributes and credentials are replaced
     * or removed, every session and refresh family ends, roles and rules naming
     * the person go, and `udb.authn.user.erased.v1` is recorded. The account id
     * stays, deactivated for good, so records that name it remain valid; the
     * username and email are free again. Messages and, with delete_files, uploaded
     * files follow. The response lists what is left. Refused for a service account
     * and for the last active admin of the tenant. Repeating it is safe.
     * </pre>
     */
    public com.udb.core.authn.services.v1.EraseUserResponse eraseUser(com.udb.core.authn.services.v1.EraseUserRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getEraseUserMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Admin-triggered password reset — sends email OTP to complete flow
     * </pre>
     */
    public com.udb.core.authn.services.v1.AdminResetPasswordResponse adminResetPassword(com.udb.core.authn.services.v1.AdminResetPasswordRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAdminResetPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Set a SERVICE ACCOUNT's password, as an admin of its tenant. A service account has
     * no mailbox for the reset code AdminResetPassword sends, and ChangePassword needs the
     * current password, so an account whose password was lost could never sign in again.
     * Refused for a person. The account's sessions are revoked, and the change is audited.
     * </pre>
     */
    public com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse setServiceAccountPassword(com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getSetServiceAccountPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Give a PERSON a temporary password, as an admin of their tenant, for a
     * deployment that hands passwords over in person instead of by email. In one
     * transaction the password is stored, the account is marked
     * password_change_required, every session and refresh family of the account
     * is revoked, and `udb.authn.user.password.reset_by_admin.v1` is recorded
     * (never the password). No sign-in issues a token until the person calls
     * CompleteRequiredPasswordChange. Refused for a service account.
     * </pre>
     */
    public com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse adminSetTemporaryPassword(com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAdminSetTemporaryPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Replace an admin-issued temporary password with the user's own. Needs no
     * token (the account cannot get one yet): the temporary password is the
     * proof. Works only while the account is password_change_required; the new
     * password must satisfy the policy and differ from the temporary one. Issues
     * no token: Login afterwards with the new password.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse completeRequiredPasswordChange(com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getCompleteRequiredPasswordChangeMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── OTP ──────────────────────────────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.SendOTPResponse sendOTP(com.udb.core.authn.services.v1.SendOTPRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getSendOTPMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.VerifyOTPResponse verifyOTP(com.udb.core.authn.services.v1.VerifyOTPRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getVerifyOTPMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ResendOTPResponse resendOTP(com.udb.core.authn.services.v1.ResendOTPRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getResendOTPMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Authentication ───────────────────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.AuthnResponse authenticate(com.udb.core.authn.services.v1.AuthnRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAuthenticateMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.LoginResponse login(com.udb.core.authn.services.v1.LoginRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getLoginMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RefreshTokenResponse refreshToken(com.udb.core.authn.services.v1.RefreshTokenRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRefreshTokenMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.LogoutResponse logout(com.udb.core.authn.services.v1.LogoutRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getLogoutMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ChangePasswordResponse changePassword(com.udb.core.authn.services.v1.ChangePasswordRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getChangePasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Token validation (called by gateway + per-service interceptors) ───────
     * </pre>
     */
    public com.udb.core.authn.services.v1.ValidateTokenResponse validateToken(com.udb.core.authn.services.v1.ValidateTokenRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getValidateTokenMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Set or replace the caller's own quick-unlock PIN, after the current password
     * or a fresh second factor. People only. Needs no scope: it is the caller's
     * own account.
     * </pre>
     */
    public com.udb.core.authn.services.v1.SetQuickUnlockPinResponse setQuickUnlockPin(com.udb.core.authn.services.v1.SetQuickUnlockPinRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getSetQuickUnlockPinMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Whether the calling, open session may be unlocked. Never signs anybody in,
     * issues or extends no token, is no second factor and no step-up. Wrong tries
     * are counted in the database; at the tenant's limit the PIN is locked until a
     * new full sign-in or an admin reset.
     * </pre>
     */
    public com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse verifyQuickUnlockPin(com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getVerifyQuickUnlockPinMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Remove the caller's own quick-unlock PIN.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse removeQuickUnlockPin(com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRemoveQuickUnlockPinMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * A tenant admin clears a person's PIN. The admin never sets or learns one.
     * </pre>
     */
    public com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse adminResetQuickUnlockPin(com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAdminResetQuickUnlockPinMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Whether a PIN is set and locked: the person's own, or for a tenant admin
     * another person's. Never the hash.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse getQuickUnlockPinStatus(com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetQuickUnlockPinStatusMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Session management ───────────────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateSessionResponse createSession(com.udb.core.authn.services.v1.CreateSessionRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getCreateSessionMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RefreshSessionResponse refreshSession(com.udb.core.authn.services.v1.RefreshSessionRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRefreshSessionMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.GetSessionResponse getSession(com.udb.core.authn.services.v1.GetSessionRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetSessionMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ListSessionsResponse listSessions(com.udb.core.authn.services.v1.ListSessionsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListSessionsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RevokeSessionResponse revokeSession(com.udb.core.authn.services.v1.RevokeSessionRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRevokeSessionMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── CSRF (server-side sessions only) ────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.ValidateCSRFResponse validateCSRF(com.udb.core.authn.services.v1.ValidateCSRFRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getValidateCSRFMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── MFA enrollment ───────────────────────────────────────────────────────
     * Step 1: initiate enrollment. TOTP returns the secret and QR URI; SMS_OTP
     * sends a code to the user's verified phone and returns verify_otp_id. SMS
     * needs a tenant MFA policy with allow_sms=true.
     * </pre>
     */
    public com.udb.core.authn.services.v1.EnrollMFAResponse enrollMFA(com.udb.core.authn.services.v1.EnrollMFARequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getEnrollMFAMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Step 2: confirm with the first authenticator-app code, or the SMS code plus
     * the verify_otp_id from step 1
     * </pre>
     */
    public com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse confirmMFAEnrollment(com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getConfirmMFAEnrollmentMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Generate a fresh set of single-use MFA recovery/backup codes (returned once;
     * any prior codes for the user are invalidated).
     * </pre>
     */
    public com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse generateRecoveryCodes(com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGenerateRecoveryCodesMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Set the per-tenant MFA enforcement policy.
     * </pre>
     */
    public com.udb.core.authn.services.v1.PutMfaPolicyResponse putMfaPolicy(com.udb.core.authn.services.v1.PutMfaPolicyRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getPutMfaPolicyMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Read the per-tenant MFA enforcement policy.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetMfaPolicyResponse getMfaPolicy(com.udb.core.authn.services.v1.GetMfaPolicyRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetMfaPolicyMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * User-initiated password reset: issues a PASSWORD_RESET OTP (delivered to the
     * account's channel). Public — no bearer required.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ForgotPasswordResponse forgotPassword(com.udb.core.authn.services.v1.ForgotPasswordRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getForgotPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Complete a password reset with the OTP from ForgotPassword (no current
     * password required). Public — the OTP is the proof of control.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ResetPasswordResponse resetPassword(com.udb.core.authn.services.v1.ResetPasswordRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getResetPasswordMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * OAuth2-style token introspection for a UDB-issued JWT.
     * </pre>
     */
    public com.udb.core.authn.services.v1.IntrospectTokenResponse introspectToken(com.udb.core.authn.services.v1.IntrospectTokenRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getIntrospectTokenMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Set the user's phone number and send an SMS verification OTP. Complete with
     * VerifyOTP (the response is verified the same way as email).
     * </pre>
     */
    public com.udb.core.authn.services.v1.SendPhoneVerificationResponse sendPhoneVerification(com.udb.core.authn.services.v1.SendPhoneVerificationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getSendPhoneVerificationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * JSON Web Key Set for verifying UDB-issued JWTs. Public.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetJwksResponse getJwks(com.udb.core.authn.services.v1.GetJwksRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetJwksMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── WebAuthn / passkeys ─────────────────────────────────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse startWebAuthnRegistration(com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getStartWebAuthnRegistrationMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse finishWebAuthnRegistration(com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getFinishWebAuthnRegistrationMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse startWebAuthnAuthentication(com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getStartWebAuthnAuthenticationMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse finishWebAuthnAuthentication(com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getFinishWebAuthnAuthenticationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Device + session revocation lifecycle (Phase 3 / I2.4) ───────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListDevicesResponse listDevices(com.udb.core.authn.services.v1.ListDevicesRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListDevicesMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RevokeDeviceResponse revokeDevice(com.udb.core.authn.services.v1.RevokeDeviceRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRevokeDeviceMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.AdminRevokeSessionResponse adminRevokeSession(com.udb.core.authn.services.v1.AdminRevokeSessionRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAdminRevokeSessionMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse adminRevokeAllUserSessions(com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAdminRevokeAllUserSessionsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse adminRevokeAllTenantSessions(com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAdminRevokeAllTenantSessionsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.EmergencyRevokeResponse emergencyRevoke(com.udb.core.authn.services.v1.EmergencyRevokeRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getEmergencyRevokeMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── MFA challenge + factor lifecycle (Phase 3 / I2.6) ────────────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.IssueMfaChallengeResponse issueMfaChallenge(com.udb.core.authn.services.v1.IssueMfaChallengeRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getIssueMfaChallengeMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.VerifyMfaChallengeResponse verifyMfaChallenge(com.udb.core.authn.services.v1.VerifyMfaChallengeRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getVerifyMfaChallengeMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ListMfaFactorsResponse listMfaFactors(com.udb.core.authn.services.v1.ListMfaFactorsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListMfaFactorsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.DisableMfaFactorResponse disableMfaFactor(com.udb.core.authn.services.v1.DisableMfaFactorRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getDisableMfaFactorMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RenamePasskeyResponse renamePasskey(com.udb.core.authn.services.v1.RenamePasskeyRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRenamePasskeyMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse revokeRecoveryCodes(com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRevokeRecoveryCodesMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.AdminResetMfaResponse adminResetMfa(com.udb.core.authn.services.v1.AdminResetMfaRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAdminResetMfaMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── WebAuthn enterprise credential lifecycle (Phase 3 / I2.7) ────────────
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse listWebAuthnCredentials(com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListWebAuthnCredentialsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse deleteWebAuthnCredential(com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getDeleteWebAuthnCredentialMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Typed service-account grants + mTLS certificate bindings (UDB-AUTH-003/007) ──
     * Create the single typed grant for a service account: immutable service
     * identity, tenant/project binding, and operator-approved scopes.
     * Admin/owner/wildcard scopes are rejected at write time (fail closed).
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse createServiceAccountGrant(com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getCreateServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Read the current typed grant for a service account; NOT_FOUND when the
     * account has no grant (the account then cannot authenticate — fail closed).
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetServiceAccountGrantResponse getServiceAccountGrant(com.udb.core.authn.services.v1.GetServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Page through the tenant's typed service-account grants (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse listServiceAccountGrants(com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListServiceAccountGrantsMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Replace a grant's approved scopes/project atomically, bumping `revision` so
     * dependent credentials and bindings detect staleness. A stale
     * expected_revision fails with FAILED_PRECONDITION (fail closed).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse replaceServiceAccountGrant(com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getReplaceServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Rotate the immutable service identity through an explicit audited CAS.
     * The revision bump invalidates all API keys and certificate bindings
     * reviewed against the prior identity; already-issued service JWTs fail the
     * current-grant identity check immediately.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse rotateServiceAccountIdentity(com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRotateServiceAccountIdentityMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Atomically transfer an ACTIVE service-account grant (its stable
     * service_identity and approved scopes) from one service account to another,
     * under revision CAS. The grant row is re-pointed from `from_user_id` to
     * `to_user_id` in a single transaction, so neither the deployment-wide
     * service_identity unique index nor the per-user unique index is ever
     * violated, and no window exists in which no account owns the identity. The
     * source account is left with no grant (its credentials no longer resolve to
     * the identity); the move is a deterministic inverse of itself. This is the
     * supported recovery path when the currently-bound account's credentials are
     * unavailable, replacing a non-atomic rotate-then-create.
     * </pre>
     */
    public com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse transferServiceAccountGrant(com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getTransferServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Revoke a service account's grant. The account (and every credential or
     * certificate binding that resolves through the grant) stops authenticating
     * immediately — fail closed, audited.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse revokeServiceAccountGrant(com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRevokeServiceAccountGrantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Bind an mTLS certificate selector to a service account. The principal is
     * always derived from the account's CURRENT grant at request time (optionally
     * attenuated by scope_subset); an unknown or misbound certificate fails closed.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateCertificateBindingResponse createCertificateBinding(com.udb.core.authn.services.v1.CreateCertificateBindingRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getCreateCertificateBindingMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Page through the tenant's mTLS certificate bindings (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListCertificateBindingsResponse listCertificateBindings(com.udb.core.authn.services.v1.ListCertificateBindingsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListCertificateBindingsMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Revoke a certificate binding. Certificates matching the selector stop
     * authenticating immediately — fail closed, audited.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RevokeCertificateBindingResponse revokeCertificateBinding(com.udb.core.authn.services.v1.RevokeCertificateBindingRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRevokeCertificateBindingMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── Cross-tenant service tokens (service-account tenant memberships) ──
     * Approve a service account that lives in another (home) tenant to act in
     * the target tenant. The caller must administer the target tenant: an admin
     * of target_tenant_id itself, of its DIRECT parent tenant, or a platform
     * admin (a home-tenant admin alone cannot). An approval from the parent
     * tenant or a platform admin may only name scopes the service account's
     * ACTIVE home grant holds. The account must be an ACTIVE service account of
     * home_tenant_id with an ACTIVE typed grant. Scopes go through the service-scope validator; expires_at is
     * required and at most one year away. Written with its audit event in one
     * transaction, in both tenants' audit trails.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse createServiceAccountTenantMembership(com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getCreateServiceAccountTenantMembershipMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Page through the memberships approved in the target tenant, newest
     * first. Same callers as CreateServiceAccountTenantMembership.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse listServiceAccountTenantMemberships(com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListServiceAccountTenantMembershipsMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Revoke a membership of the target tenant (same callers as
     * CreateServiceAccountTenantMembership). Every token already minted
     * from it stops validating immediately (fail closed, audited in both
     * tenants).
     * </pre>
     */
    public com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse revokeServiceAccountTenantMembership(com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRevokeServiceAccountTenantMembershipMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Exchange a service account's HOME bearer for a short-lived access token
     * in a tenant that approved it (ServiceAccountTenantMembership). Service
     * accounts only, and never with a token minted by this RPC. The token's
     * subject is the service account, its tenant/project are the target, its
     * scopes are requested_scopes within the membership's approved scopes (all
     * of them when empty), its service identity is the home grant's, and it
     * carries `home_tenant_id` and the membership pin. Lifetime: at most 15
     * minutes and never past the membership's expiry; no refresh token, no
     * session. Every use re-checks the membership (ACTIVE, same revision), the
     * home grant and the account. No, expired or revoked membership: one
     * uniform PERMISSION_DENIED.
     * The tenants a service account can reach: its own ACTIVE, unexpired memberships,
     * whose home is the caller's tenant. Called with the same home service bearer and
     * scope as ExchangeServiceTokenForTenant, so a service can learn where to exchange.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse listOwnTenantMemberships(com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListOwnTenantMembershipsMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse exchangeServiceTokenForTenant(com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getExchangeServiceTokenForTenantMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Delegated job tokens (RFC 8693-style token exchange): a service exchanges
     * a user's current access token for a token a durable async job uses to act
     * for that user. The caller is a service account's own bearer whose ACTIVE
     * grant holds udb:token:delegate, in the SAME tenant as the user's token.
     * The user's token must be a valid, unexpired, unrevoked USER access token
     * (not a service, membership or delegated token). The minted token's
     * subject, tenant and project are the user's; its RFC 8693 `act` claim
     * names the service; it carries the requested purpose (signed, so the
     * purpose counts as verified), the job_id and `delegated: true`; its scopes
     * are those both the user's token and the service's grant allow (never
     * udb:token:delegate). Lifetime: ttl_seconds, at most
     * UDB_DELEGATED_TOKEN_MAX_TTL (24 hours by default); no refresh token, never
     * exchanged again. Every use re-checks that the user is active and not
     * revoked, that the jti is not revoked, and that the service still holds an
     * ACTIVE grant with udb:token:delegate. Every mint and use is audited
     * (udb.authn.token.delegated.v1, udb.authn.token.delegated.used.v1).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ExchangeTokenForJobResponse exchangeTokenForJob(com.udb.core.authn.services.v1.ExchangeTokenForJobRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getExchangeTokenForJobMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Replace the tenant's sign-in policy: whether passwords are required, the
     * channels sign-in codes may go over, the magic-link page and the step-up
     * rules. Only an administrator of that tenant (or a cross-tenant admin).
     * </pre>
     */
    public com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse putTenantAuthPolicy(com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getPutTenantAuthPolicyMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Read the tenant's sign-in policy (the defaults when none was written).
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse getTenantAuthPolicy(com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetTenantAuthPolicyMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Send a one-time sign-in code (or, for EMAIL, a magic link) to a phone or
     * email address of the tenant. Public. The answer is the same whether or not
     * the address belongs to an account and whether or not the tenant enabled
     * the channel; only a real, enabled account is sent anything.
     * </pre>
     */
    public com.udb.core.authn.services.v1.SendLoginOtpResponse sendLoginOtp(com.udb.core.authn.services.v1.SendLoginOtpRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getSendLoginOtpMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Sign in with the code from SendLoginOtp (or the otp_id + code of a magic
     * link). Public. Returns the same credentials as Login: access token,
     * rotating refresh token, session and CSRF token.
     * </pre>
     */
    public com.udb.core.authn.services.v1.LoginWithOtpResponse loginWithOtp(com.udb.core.authn.services.v1.LoginWithOtpRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getLoginWithOtpMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── 0.6.6 OIDC sign-in RPCs [OIDC] ──
     * "Sign in with Google / Microsoft / any OpenID provider" through a tenant
     * IdentityProvider (kind OIDC). Browser flow: StartOidcLogin returns the
     * provider's authorization URL (authorization code + PKCE S256 + nonce,
     * state stored server-side for 10 minutes, single use); the provider
     * redirects to an allowlisted redirect_uri with code + state, and
     * FinishOidcLogin exchanges the code, verifies the ID token and returns the
     * same credentials as Login. Native apps that already hold an ID token call
     * LoginWithOidcIdToken. Users resolve exactly like ResolveExternalIdentity:
     * an existing link, the provider's account-linking policy, or JIT
     * provisioning under its jit_policy.
     * </pre>
     */
    public com.udb.core.authn.services.v1.StartOidcLoginResponse startOidcLogin(com.udb.core.authn.services.v1.StartOidcLoginRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getStartOidcLoginMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.FinishOidcLoginResponse finishOidcLogin(com.udb.core.authn.services.v1.FinishOidcLoginRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getFinishOidcLoginMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse loginWithOidcIdToken(com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getLoginWithOidcIdTokenMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * ── 0.6.6 invitations RPCs [INVITATIONS] ──
     * Invite a person into the caller's tenant with a set of roles. The
     * invitee proves the invitation's channel on acceptance: an SMS or email
     * code sent to `address`, a sign-in with the tenant identity provider
     * (OIDC), or a new passkey (PASSKEY). SMS/EMAIL invitations are sent at
     * once (event `authn.invitation`, link from the tenant auth policy's
     * magic_link_base_url); the accept token is returned once and only its hash
     * is stored. Reserved platform roles are refused; organization_owner needs a
     * caller who holds it, or a cross-tenant admin.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CreateInvitationResponse createInvitation(com.udb.core.authn.services.v1.CreateInvitationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getCreateInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Page through the caller's tenant's invitations, newest first, optionally
     * by status.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ListInvitationsResponse listInvitations(com.udb.core.authn.services.v1.ListInvitationsRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListInvitationsMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Revoke a PENDING invitation of the caller's tenant: its link stops
     * working at once and the account acceptance had started for (if any) is
     * deleted. Already accepted, revoked or expired: revoked=false, nothing
     * changes.
     * </pre>
     */
    public com.udb.core.authn.services.v1.RevokeInvitationResponse revokeInvitation(com.udb.core.authn.services.v1.RevokeInvitationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRevokeInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Send a PENDING SMS/EMAIL invitation again with a NEW accept token (the
     * previous link stops working). At most 5 messages per invitation, at least
     * 60 seconds apart (RESOURCE_EXHAUSTED with a retry delay otherwise).
     * </pre>
     */
    public com.udb.core.authn.services.v1.ResendInvitationResponse resendInvitation(com.udb.core.authn.services.v1.ResendInvitationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getResendInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * What an invitee sees before accepting: tenant name, channel, roles,
     * expiry and the masked address. Public. An unknown, expired, revoked or
     * accepted invitation, or a wrong token, is one identical refusal.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetInvitationResponse getInvitation(com.udb.core.authn.services.v1.GetInvitationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Begin accepting an invitation. Public. SMS/EMAIL: sends a one-time code
     * to the invitation address (OTP cooldown applies). PASSKEY: returns
     * WebAuthn registration options. OIDC: returns the identity provider's
     * authorization URL. Same refusal as GetInvitation for an unusable
     * invitation.
     * </pre>
     */
    public com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse startInvitationAcceptance(com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getStartInvitationAcceptanceMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Accept an invitation with the channel proof. Public. Creates the ACTIVE
     * account in the invitation's tenant and project with the proven channel
     * verified (phone, email, linked identity or passkey), binds the invited
     * roles, marks the invitation ACCEPTED and signs the account in: the same
     * credentials as Login. An unusable invitation is the same refusal as
     * GetInvitation; a taken username is ALREADY_EXISTS on `username`.
     * </pre>
     */
    public com.udb.core.authn.services.v1.AcceptInvitationResponse acceptInvitation(com.udb.core.authn.services.v1.AcceptInvitationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getAcceptInvitationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Check a step-up token before a protected action. A resource server sends
     * the token the user got from VerifyMfaChallenge and the action it is about
     * to perform; the answer says whether the tenant's step-up rule for that
     * action is met: same action, an allowed second factor, proven recently
     * enough, by the calling user, in a session that is still live.
     * </pre>
     */
    public com.udb.core.authn.services.v1.CheckStepUpResponse checkStepUp(com.udb.core.authn.services.v1.CheckStepUpRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getCheckStepUpMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Start signing in a device that has no browser or keyboard (OAuth 2.0 device
     * authorization grant, RFC 8628). Returns a secret device_code to poll with and
     * a short user_code to show. Both stop working after 10 minutes. Refused unless
     * the tenant's sign-in policy sets device_sign_in_enabled.
     * </pre>
     */
    public com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse startDeviceAuthorization(com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getStartDeviceAuthorizationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Look up a user_code before deciding: which client and device asks, and from
     * where. The caller must be a signed-in person of the same tenant; any other code
     * is NOT_FOUND.
     * </pre>
     */
    public com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse getDeviceAuthorization(com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetDeviceAuthorizationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Approve a device sign-in as the calling person. The device then gets one
     * ordinary session of that person. An account or tenant that needs a second
     * factor must have signed in with two factors or send a step-up token.
     * </pre>
     */
    public com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse approveDeviceAuthorization(com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getApproveDeviceAuthorizationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * Deny a device sign-in. The device's next poll answers ACCESS_DENIED.
     * </pre>
     */
    public com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse denyDeviceAuthorization(com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getDenyDeviceAuthorizationMethod(), getCallOptions(), request);
    }

    /**
     * <pre>
     * The device asks whether it was approved, no faster than interval_seconds.
     * Pending, too fast, denied and expired are answers in `status`, not errors.
     * APPROVED is answered once and carries the session; after that the device_code
     * is refused like an unknown one.
     * </pre>
     */
    public com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse pollDeviceAuthorization(com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getPollDeviceAuthorizationMethod(), getCallOptions(), request);
    }
  }

  /**
   * A stub to allow clients to do ListenableFuture-style rpc calls to service AuthnService.
   * <pre>
   * ---------------------------------------------------------------------------
   * AuthnService — native and hybrid authentication for UDB-backed projects.
   * HTTP prefix: /v1/auth
   * URL conventions (Rule 07): snake_case paths, :&lt;verb&gt; custom method suffix, kebab-case query params.
   * Auth method routing is policy-driven. Typical deployments use server-side
   * sessions for browser clients, JWT for APIs/desktop/mobile clients, API keys
   * for service integrations, and external OIDC/SAML/JWT proofs for hybrid auth.
   * ---------------------------------------------------------------------------
   * </pre>
   */
  public static final class AuthnServiceFutureStub
      extends io.grpc.stub.AbstractFutureStub<AuthnServiceFutureStub> {
    private AuthnServiceFutureStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected AuthnServiceFutureStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new AuthnServiceFutureStub(channel, callOptions);
    }

    /**
     * <pre>
     * ── User management (admin-only) ─────────────────────────────────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.CreateUserResponse> createUser(
        com.udb.core.authn.services.v1.CreateUserRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getCreateUserMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetUserResponse> getUser(
        com.udb.core.authn.services.v1.GetUserRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetUserMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListUsersResponse> listUsers(
        com.udb.core.authn.services.v1.ListUsersRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListUsersMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.UpdateUserResponse> updateUser(
        com.udb.core.authn.services.v1.UpdateUserRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getUpdateUserMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ChangeUserStatusResponse> changeUserStatus(
        com.udb.core.authn.services.v1.ChangeUserStatusRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getChangeUserStatusMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Erase a PERSON's account, as an admin of their tenant. In one transaction
     * the username, email, phone, name, attributes and credentials are replaced
     * or removed, every session and refresh family ends, roles and rules naming
     * the person go, and `udb.authn.user.erased.v1` is recorded. The account id
     * stays, deactivated for good, so records that name it remain valid; the
     * username and email are free again. Messages and, with delete_files, uploaded
     * files follow. The response lists what is left. Refused for a service account
     * and for the last active admin of the tenant. Repeating it is safe.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.EraseUserResponse> eraseUser(
        com.udb.core.authn.services.v1.EraseUserRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getEraseUserMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Admin-triggered password reset — sends email OTP to complete flow
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AdminResetPasswordResponse> adminResetPassword(
        com.udb.core.authn.services.v1.AdminResetPasswordRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAdminResetPasswordMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Set a SERVICE ACCOUNT's password, as an admin of its tenant. A service account has
     * no mailbox for the reset code AdminResetPassword sends, and ChangePassword needs the
     * current password, so an account whose password was lost could never sign in again.
     * Refused for a person. The account's sessions are revoked, and the change is audited.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse> setServiceAccountPassword(
        com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getSetServiceAccountPasswordMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Give a PERSON a temporary password, as an admin of their tenant, for a
     * deployment that hands passwords over in person instead of by email. In one
     * transaction the password is stored, the account is marked
     * password_change_required, every session and refresh family of the account
     * is revoked, and `udb.authn.user.password.reset_by_admin.v1` is recorded
     * (never the password). No sign-in issues a token until the person calls
     * CompleteRequiredPasswordChange. Refused for a service account.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse> adminSetTemporaryPassword(
        com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAdminSetTemporaryPasswordMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Replace an admin-issued temporary password with the user's own. Needs no
     * token (the account cannot get one yet): the temporary password is the
     * proof. Works only while the account is password_change_required; the new
     * password must satisfy the policy and differ from the temporary one. Issues
     * no token: Login afterwards with the new password.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse> completeRequiredPasswordChange(
        com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getCompleteRequiredPasswordChangeMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── OTP ──────────────────────────────────────────────────────────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.SendOTPResponse> sendOTP(
        com.udb.core.authn.services.v1.SendOTPRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getSendOTPMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.VerifyOTPResponse> verifyOTP(
        com.udb.core.authn.services.v1.VerifyOTPRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getVerifyOTPMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ResendOTPResponse> resendOTP(
        com.udb.core.authn.services.v1.ResendOTPRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getResendOTPMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── Authentication ───────────────────────────────────────────────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AuthnResponse> authenticate(
        com.udb.core.authn.services.v1.AuthnRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAuthenticateMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.LoginResponse> login(
        com.udb.core.authn.services.v1.LoginRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getLoginMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RefreshTokenResponse> refreshToken(
        com.udb.core.authn.services.v1.RefreshTokenRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRefreshTokenMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.LogoutResponse> logout(
        com.udb.core.authn.services.v1.LogoutRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getLogoutMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ChangePasswordResponse> changePassword(
        com.udb.core.authn.services.v1.ChangePasswordRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getChangePasswordMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── Token validation (called by gateway + per-service interceptors) ───────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ValidateTokenResponse> validateToken(
        com.udb.core.authn.services.v1.ValidateTokenRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getValidateTokenMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Set or replace the caller's own quick-unlock PIN, after the current password
     * or a fresh second factor. People only. Needs no scope: it is the caller's
     * own account.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.SetQuickUnlockPinResponse> setQuickUnlockPin(
        com.udb.core.authn.services.v1.SetQuickUnlockPinRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getSetQuickUnlockPinMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Whether the calling, open session may be unlocked. Never signs anybody in,
     * issues or extends no token, is no second factor and no step-up. Wrong tries
     * are counted in the database; at the tenant's limit the PIN is locked until a
     * new full sign-in or an admin reset.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse> verifyQuickUnlockPin(
        com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getVerifyQuickUnlockPinMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Remove the caller's own quick-unlock PIN.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse> removeQuickUnlockPin(
        com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRemoveQuickUnlockPinMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * A tenant admin clears a person's PIN. The admin never sets or learns one.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse> adminResetQuickUnlockPin(
        com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAdminResetQuickUnlockPinMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Whether a PIN is set and locked: the person's own, or for a tenant admin
     * another person's. Never the hash.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse> getQuickUnlockPinStatus(
        com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetQuickUnlockPinStatusMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── Session management ───────────────────────────────────────────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.CreateSessionResponse> createSession(
        com.udb.core.authn.services.v1.CreateSessionRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getCreateSessionMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RefreshSessionResponse> refreshSession(
        com.udb.core.authn.services.v1.RefreshSessionRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRefreshSessionMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetSessionResponse> getSession(
        com.udb.core.authn.services.v1.GetSessionRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetSessionMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListSessionsResponse> listSessions(
        com.udb.core.authn.services.v1.ListSessionsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListSessionsMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RevokeSessionResponse> revokeSession(
        com.udb.core.authn.services.v1.RevokeSessionRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRevokeSessionMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── CSRF (server-side sessions only) ────────────────────────────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ValidateCSRFResponse> validateCSRF(
        com.udb.core.authn.services.v1.ValidateCSRFRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getValidateCSRFMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── MFA enrollment ───────────────────────────────────────────────────────
     * Step 1: initiate enrollment. TOTP returns the secret and QR URI; SMS_OTP
     * sends a code to the user's verified phone and returns verify_otp_id. SMS
     * needs a tenant MFA policy with allow_sms=true.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.EnrollMFAResponse> enrollMFA(
        com.udb.core.authn.services.v1.EnrollMFARequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getEnrollMFAMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Step 2: confirm with the first authenticator-app code, or the SMS code plus
     * the verify_otp_id from step 1
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse> confirmMFAEnrollment(
        com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getConfirmMFAEnrollmentMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Generate a fresh set of single-use MFA recovery/backup codes (returned once;
     * any prior codes for the user are invalidated).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse> generateRecoveryCodes(
        com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGenerateRecoveryCodesMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Set the per-tenant MFA enforcement policy.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.PutMfaPolicyResponse> putMfaPolicy(
        com.udb.core.authn.services.v1.PutMfaPolicyRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getPutMfaPolicyMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Read the per-tenant MFA enforcement policy.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetMfaPolicyResponse> getMfaPolicy(
        com.udb.core.authn.services.v1.GetMfaPolicyRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetMfaPolicyMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * User-initiated password reset: issues a PASSWORD_RESET OTP (delivered to the
     * account's channel). Public — no bearer required.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ForgotPasswordResponse> forgotPassword(
        com.udb.core.authn.services.v1.ForgotPasswordRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getForgotPasswordMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Complete a password reset with the OTP from ForgotPassword (no current
     * password required). Public — the OTP is the proof of control.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ResetPasswordResponse> resetPassword(
        com.udb.core.authn.services.v1.ResetPasswordRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getResetPasswordMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * OAuth2-style token introspection for a UDB-issued JWT.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.IntrospectTokenResponse> introspectToken(
        com.udb.core.authn.services.v1.IntrospectTokenRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getIntrospectTokenMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Set the user's phone number and send an SMS verification OTP. Complete with
     * VerifyOTP (the response is verified the same way as email).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.SendPhoneVerificationResponse> sendPhoneVerification(
        com.udb.core.authn.services.v1.SendPhoneVerificationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getSendPhoneVerificationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * JSON Web Key Set for verifying UDB-issued JWTs. Public.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetJwksResponse> getJwks(
        com.udb.core.authn.services.v1.GetJwksRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetJwksMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── WebAuthn / passkeys ─────────────────────────────────────────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse> startWebAuthnRegistration(
        com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getStartWebAuthnRegistrationMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse> finishWebAuthnRegistration(
        com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getFinishWebAuthnRegistrationMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse> startWebAuthnAuthentication(
        com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getStartWebAuthnAuthenticationMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse> finishWebAuthnAuthentication(
        com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getFinishWebAuthnAuthenticationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── Device + session revocation lifecycle (Phase 3 / I2.4) ───────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListDevicesResponse> listDevices(
        com.udb.core.authn.services.v1.ListDevicesRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListDevicesMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RevokeDeviceResponse> revokeDevice(
        com.udb.core.authn.services.v1.RevokeDeviceRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRevokeDeviceMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AdminRevokeSessionResponse> adminRevokeSession(
        com.udb.core.authn.services.v1.AdminRevokeSessionRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAdminRevokeSessionMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse> adminRevokeAllUserSessions(
        com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAdminRevokeAllUserSessionsMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse> adminRevokeAllTenantSessions(
        com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAdminRevokeAllTenantSessionsMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.EmergencyRevokeResponse> emergencyRevoke(
        com.udb.core.authn.services.v1.EmergencyRevokeRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getEmergencyRevokeMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── MFA challenge + factor lifecycle (Phase 3 / I2.6) ────────────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.IssueMfaChallengeResponse> issueMfaChallenge(
        com.udb.core.authn.services.v1.IssueMfaChallengeRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getIssueMfaChallengeMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.VerifyMfaChallengeResponse> verifyMfaChallenge(
        com.udb.core.authn.services.v1.VerifyMfaChallengeRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getVerifyMfaChallengeMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListMfaFactorsResponse> listMfaFactors(
        com.udb.core.authn.services.v1.ListMfaFactorsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListMfaFactorsMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.DisableMfaFactorResponse> disableMfaFactor(
        com.udb.core.authn.services.v1.DisableMfaFactorRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getDisableMfaFactorMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RenamePasskeyResponse> renamePasskey(
        com.udb.core.authn.services.v1.RenamePasskeyRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRenamePasskeyMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse> revokeRecoveryCodes(
        com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRevokeRecoveryCodesMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AdminResetMfaResponse> adminResetMfa(
        com.udb.core.authn.services.v1.AdminResetMfaRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAdminResetMfaMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── WebAuthn enterprise credential lifecycle (Phase 3 / I2.7) ────────────
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse> listWebAuthnCredentials(
        com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListWebAuthnCredentialsMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse> deleteWebAuthnCredential(
        com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getDeleteWebAuthnCredentialMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── Typed service-account grants + mTLS certificate bindings (UDB-AUTH-003/007) ──
     * Create the single typed grant for a service account: immutable service
     * identity, tenant/project binding, and operator-approved scopes.
     * Admin/owner/wildcard scopes are rejected at write time (fail closed).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse> createServiceAccountGrant(
        com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getCreateServiceAccountGrantMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Read the current typed grant for a service account; NOT_FOUND when the
     * account has no grant (the account then cannot authenticate — fail closed).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetServiceAccountGrantResponse> getServiceAccountGrant(
        com.udb.core.authn.services.v1.GetServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetServiceAccountGrantMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Page through the tenant's typed service-account grants (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse> listServiceAccountGrants(
        com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListServiceAccountGrantsMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Replace a grant's approved scopes/project atomically, bumping `revision` so
     * dependent credentials and bindings detect staleness. A stale
     * expected_revision fails with FAILED_PRECONDITION (fail closed).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse> replaceServiceAccountGrant(
        com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getReplaceServiceAccountGrantMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Rotate the immutable service identity through an explicit audited CAS.
     * The revision bump invalidates all API keys and certificate bindings
     * reviewed against the prior identity; already-issued service JWTs fail the
     * current-grant identity check immediately.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse> rotateServiceAccountIdentity(
        com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRotateServiceAccountIdentityMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Atomically transfer an ACTIVE service-account grant (its stable
     * service_identity and approved scopes) from one service account to another,
     * under revision CAS. The grant row is re-pointed from `from_user_id` to
     * `to_user_id` in a single transaction, so neither the deployment-wide
     * service_identity unique index nor the per-user unique index is ever
     * violated, and no window exists in which no account owns the identity. The
     * source account is left with no grant (its credentials no longer resolve to
     * the identity); the move is a deterministic inverse of itself. This is the
     * supported recovery path when the currently-bound account's credentials are
     * unavailable, replacing a non-atomic rotate-then-create.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse> transferServiceAccountGrant(
        com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getTransferServiceAccountGrantMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Revoke a service account's grant. The account (and every credential or
     * certificate binding that resolves through the grant) stops authenticating
     * immediately — fail closed, audited.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse> revokeServiceAccountGrant(
        com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRevokeServiceAccountGrantMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Bind an mTLS certificate selector to a service account. The principal is
     * always derived from the account's CURRENT grant at request time (optionally
     * attenuated by scope_subset); an unknown or misbound certificate fails closed.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.CreateCertificateBindingResponse> createCertificateBinding(
        com.udb.core.authn.services.v1.CreateCertificateBindingRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getCreateCertificateBindingMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Page through the tenant's mTLS certificate bindings (tenant-scoped;
     * cross-tenant reads are rejected).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListCertificateBindingsResponse> listCertificateBindings(
        com.udb.core.authn.services.v1.ListCertificateBindingsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListCertificateBindingsMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Revoke a certificate binding. Certificates matching the selector stop
     * authenticating immediately — fail closed, audited.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RevokeCertificateBindingResponse> revokeCertificateBinding(
        com.udb.core.authn.services.v1.RevokeCertificateBindingRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRevokeCertificateBindingMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── Cross-tenant service tokens (service-account tenant memberships) ──
     * Approve a service account that lives in another (home) tenant to act in
     * the target tenant. The caller must administer the target tenant: an admin
     * of target_tenant_id itself, of its DIRECT parent tenant, or a platform
     * admin (a home-tenant admin alone cannot). An approval from the parent
     * tenant or a platform admin may only name scopes the service account's
     * ACTIVE home grant holds. The account must be an ACTIVE service account of
     * home_tenant_id with an ACTIVE typed grant. Scopes go through the service-scope validator; expires_at is
     * required and at most one year away. Written with its audit event in one
     * transaction, in both tenants' audit trails.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse> createServiceAccountTenantMembership(
        com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getCreateServiceAccountTenantMembershipMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Page through the memberships approved in the target tenant, newest
     * first. Same callers as CreateServiceAccountTenantMembership.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse> listServiceAccountTenantMemberships(
        com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListServiceAccountTenantMembershipsMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Revoke a membership of the target tenant (same callers as
     * CreateServiceAccountTenantMembership). Every token already minted
     * from it stops validating immediately (fail closed, audited in both
     * tenants).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse> revokeServiceAccountTenantMembership(
        com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRevokeServiceAccountTenantMembershipMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Exchange a service account's HOME bearer for a short-lived access token
     * in a tenant that approved it (ServiceAccountTenantMembership). Service
     * accounts only, and never with a token minted by this RPC. The token's
     * subject is the service account, its tenant/project are the target, its
     * scopes are requested_scopes within the membership's approved scopes (all
     * of them when empty), its service identity is the home grant's, and it
     * carries `home_tenant_id` and the membership pin. Lifetime: at most 15
     * minutes and never past the membership's expiry; no refresh token, no
     * session. Every use re-checks the membership (ACTIVE, same revision), the
     * home grant and the account. No, expired or revoked membership: one
     * uniform PERMISSION_DENIED.
     * The tenants a service account can reach: its own ACTIVE, unexpired memberships,
     * whose home is the caller's tenant. Called with the same home service bearer and
     * scope as ExchangeServiceTokenForTenant, so a service can learn where to exchange.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse> listOwnTenantMemberships(
        com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListOwnTenantMembershipsMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse> exchangeServiceTokenForTenant(
        com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getExchangeServiceTokenForTenantMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Delegated job tokens (RFC 8693-style token exchange): a service exchanges
     * a user's current access token for a token a durable async job uses to act
     * for that user. The caller is a service account's own bearer whose ACTIVE
     * grant holds udb:token:delegate, in the SAME tenant as the user's token.
     * The user's token must be a valid, unexpired, unrevoked USER access token
     * (not a service, membership or delegated token). The minted token's
     * subject, tenant and project are the user's; its RFC 8693 `act` claim
     * names the service; it carries the requested purpose (signed, so the
     * purpose counts as verified), the job_id and `delegated: true`; its scopes
     * are those both the user's token and the service's grant allow (never
     * udb:token:delegate). Lifetime: ttl_seconds, at most
     * UDB_DELEGATED_TOKEN_MAX_TTL (24 hours by default); no refresh token, never
     * exchanged again. Every use re-checks that the user is active and not
     * revoked, that the jti is not revoked, and that the service still holds an
     * ACTIVE grant with udb:token:delegate. Every mint and use is audited
     * (udb.authn.token.delegated.v1, udb.authn.token.delegated.used.v1).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ExchangeTokenForJobResponse> exchangeTokenForJob(
        com.udb.core.authn.services.v1.ExchangeTokenForJobRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getExchangeTokenForJobMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Replace the tenant's sign-in policy: whether passwords are required, the
     * channels sign-in codes may go over, the magic-link page and the step-up
     * rules. Only an administrator of that tenant (or a cross-tenant admin).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse> putTenantAuthPolicy(
        com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getPutTenantAuthPolicyMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Read the tenant's sign-in policy (the defaults when none was written).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse> getTenantAuthPolicy(
        com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetTenantAuthPolicyMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Send a one-time sign-in code (or, for EMAIL, a magic link) to a phone or
     * email address of the tenant. Public. The answer is the same whether or not
     * the address belongs to an account and whether or not the tenant enabled
     * the channel; only a real, enabled account is sent anything.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.SendLoginOtpResponse> sendLoginOtp(
        com.udb.core.authn.services.v1.SendLoginOtpRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getSendLoginOtpMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Sign in with the code from SendLoginOtp (or the otp_id + code of a magic
     * link). Public. Returns the same credentials as Login: access token,
     * rotating refresh token, session and CSRF token.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.LoginWithOtpResponse> loginWithOtp(
        com.udb.core.authn.services.v1.LoginWithOtpRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getLoginWithOtpMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── 0.6.6 OIDC sign-in RPCs [OIDC] ──
     * "Sign in with Google / Microsoft / any OpenID provider" through a tenant
     * IdentityProvider (kind OIDC). Browser flow: StartOidcLogin returns the
     * provider's authorization URL (authorization code + PKCE S256 + nonce,
     * state stored server-side for 10 minutes, single use); the provider
     * redirects to an allowlisted redirect_uri with code + state, and
     * FinishOidcLogin exchanges the code, verifies the ID token and returns the
     * same credentials as Login. Native apps that already hold an ID token call
     * LoginWithOidcIdToken. Users resolve exactly like ResolveExternalIdentity:
     * an existing link, the provider's account-linking policy, or JIT
     * provisioning under its jit_policy.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.StartOidcLoginResponse> startOidcLogin(
        com.udb.core.authn.services.v1.StartOidcLoginRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getStartOidcLoginMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.FinishOidcLoginResponse> finishOidcLogin(
        com.udb.core.authn.services.v1.FinishOidcLoginRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getFinishOidcLoginMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse> loginWithOidcIdToken(
        com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getLoginWithOidcIdTokenMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * ── 0.6.6 invitations RPCs [INVITATIONS] ──
     * Invite a person into the caller's tenant with a set of roles. The
     * invitee proves the invitation's channel on acceptance: an SMS or email
     * code sent to `address`, a sign-in with the tenant identity provider
     * (OIDC), or a new passkey (PASSKEY). SMS/EMAIL invitations are sent at
     * once (event `authn.invitation`, link from the tenant auth policy's
     * magic_link_base_url); the accept token is returned once and only its hash
     * is stored. Reserved platform roles are refused; organization_owner needs a
     * caller who holds it, or a cross-tenant admin.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.CreateInvitationResponse> createInvitation(
        com.udb.core.authn.services.v1.CreateInvitationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getCreateInvitationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Page through the caller's tenant's invitations, newest first, optionally
     * by status.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ListInvitationsResponse> listInvitations(
        com.udb.core.authn.services.v1.ListInvitationsRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListInvitationsMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Revoke a PENDING invitation of the caller's tenant: its link stops
     * working at once and the account acceptance had started for (if any) is
     * deleted. Already accepted, revoked or expired: revoked=false, nothing
     * changes.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.RevokeInvitationResponse> revokeInvitation(
        com.udb.core.authn.services.v1.RevokeInvitationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRevokeInvitationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Send a PENDING SMS/EMAIL invitation again with a NEW accept token (the
     * previous link stops working). At most 5 messages per invitation, at least
     * 60 seconds apart (RESOURCE_EXHAUSTED with a retry delay otherwise).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ResendInvitationResponse> resendInvitation(
        com.udb.core.authn.services.v1.ResendInvitationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getResendInvitationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * What an invitee sees before accepting: tenant name, channel, roles,
     * expiry and the masked address. Public. An unknown, expired, revoked or
     * accepted invitation, or a wrong token, is one identical refusal.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetInvitationResponse> getInvitation(
        com.udb.core.authn.services.v1.GetInvitationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetInvitationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Begin accepting an invitation. Public. SMS/EMAIL: sends a one-time code
     * to the invitation address (OTP cooldown applies). PASSKEY: returns
     * WebAuthn registration options. OIDC: returns the identity provider's
     * authorization URL. Same refusal as GetInvitation for an unusable
     * invitation.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse> startInvitationAcceptance(
        com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getStartInvitationAcceptanceMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Accept an invitation with the channel proof. Public. Creates the ACTIVE
     * account in the invitation's tenant and project with the proven channel
     * verified (phone, email, linked identity or passkey), binds the invited
     * roles, marks the invitation ACCEPTED and signs the account in: the same
     * credentials as Login. An unusable invitation is the same refusal as
     * GetInvitation; a taken username is ALREADY_EXISTS on `username`.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.AcceptInvitationResponse> acceptInvitation(
        com.udb.core.authn.services.v1.AcceptInvitationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getAcceptInvitationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Check a step-up token before a protected action. A resource server sends
     * the token the user got from VerifyMfaChallenge and the action it is about
     * to perform; the answer says whether the tenant's step-up rule for that
     * action is met: same action, an allowed second factor, proven recently
     * enough, by the calling user, in a session that is still live.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.CheckStepUpResponse> checkStepUp(
        com.udb.core.authn.services.v1.CheckStepUpRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getCheckStepUpMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Start signing in a device that has no browser or keyboard (OAuth 2.0 device
     * authorization grant, RFC 8628). Returns a secret device_code to poll with and
     * a short user_code to show. Both stop working after 10 minutes. Refused unless
     * the tenant's sign-in policy sets device_sign_in_enabled.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse> startDeviceAuthorization(
        com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getStartDeviceAuthorizationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Look up a user_code before deciding: which client and device asks, and from
     * where. The caller must be a signed-in person of the same tenant; any other code
     * is NOT_FOUND.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse> getDeviceAuthorization(
        com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetDeviceAuthorizationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Approve a device sign-in as the calling person. The device then gets one
     * ordinary session of that person. An account or tenant that needs a second
     * factor must have signed in with two factors or send a step-up token.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse> approveDeviceAuthorization(
        com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getApproveDeviceAuthorizationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * Deny a device sign-in. The device's next poll answers ACCESS_DENIED.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse> denyDeviceAuthorization(
        com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getDenyDeviceAuthorizationMethod(), getCallOptions()), request);
    }

    /**
     * <pre>
     * The device asks whether it was approved, no faster than interval_seconds.
     * Pending, too fast, denied and expired are answers in `status`, not errors.
     * APPROVED is answered once and carries the session; after that the device_code
     * is refused like an unknown one.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse> pollDeviceAuthorization(
        com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getPollDeviceAuthorizationMethod(), getCallOptions()), request);
    }
  }

  private static final int METHODID_CREATE_USER = 0;
  private static final int METHODID_GET_USER = 1;
  private static final int METHODID_LIST_USERS = 2;
  private static final int METHODID_UPDATE_USER = 3;
  private static final int METHODID_CHANGE_USER_STATUS = 4;
  private static final int METHODID_ERASE_USER = 5;
  private static final int METHODID_ADMIN_RESET_PASSWORD = 6;
  private static final int METHODID_SET_SERVICE_ACCOUNT_PASSWORD = 7;
  private static final int METHODID_ADMIN_SET_TEMPORARY_PASSWORD = 8;
  private static final int METHODID_COMPLETE_REQUIRED_PASSWORD_CHANGE = 9;
  private static final int METHODID_SEND_OTP = 10;
  private static final int METHODID_VERIFY_OTP = 11;
  private static final int METHODID_RESEND_OTP = 12;
  private static final int METHODID_AUTHENTICATE = 13;
  private static final int METHODID_LOGIN = 14;
  private static final int METHODID_REFRESH_TOKEN = 15;
  private static final int METHODID_LOGOUT = 16;
  private static final int METHODID_CHANGE_PASSWORD = 17;
  private static final int METHODID_VALIDATE_TOKEN = 18;
  private static final int METHODID_SET_QUICK_UNLOCK_PIN = 19;
  private static final int METHODID_VERIFY_QUICK_UNLOCK_PIN = 20;
  private static final int METHODID_REMOVE_QUICK_UNLOCK_PIN = 21;
  private static final int METHODID_ADMIN_RESET_QUICK_UNLOCK_PIN = 22;
  private static final int METHODID_GET_QUICK_UNLOCK_PIN_STATUS = 23;
  private static final int METHODID_CREATE_SESSION = 24;
  private static final int METHODID_REFRESH_SESSION = 25;
  private static final int METHODID_GET_SESSION = 26;
  private static final int METHODID_LIST_SESSIONS = 27;
  private static final int METHODID_REVOKE_SESSION = 28;
  private static final int METHODID_VALIDATE_CSRF = 29;
  private static final int METHODID_ENROLL_MFA = 30;
  private static final int METHODID_CONFIRM_MFAENROLLMENT = 31;
  private static final int METHODID_GENERATE_RECOVERY_CODES = 32;
  private static final int METHODID_PUT_MFA_POLICY = 33;
  private static final int METHODID_GET_MFA_POLICY = 34;
  private static final int METHODID_FORGOT_PASSWORD = 35;
  private static final int METHODID_RESET_PASSWORD = 36;
  private static final int METHODID_INTROSPECT_TOKEN = 37;
  private static final int METHODID_SEND_PHONE_VERIFICATION = 38;
  private static final int METHODID_GET_JWKS = 39;
  private static final int METHODID_START_WEB_AUTHN_REGISTRATION = 40;
  private static final int METHODID_FINISH_WEB_AUTHN_REGISTRATION = 41;
  private static final int METHODID_START_WEB_AUTHN_AUTHENTICATION = 42;
  private static final int METHODID_FINISH_WEB_AUTHN_AUTHENTICATION = 43;
  private static final int METHODID_LIST_DEVICES = 44;
  private static final int METHODID_REVOKE_DEVICE = 45;
  private static final int METHODID_ADMIN_REVOKE_SESSION = 46;
  private static final int METHODID_ADMIN_REVOKE_ALL_USER_SESSIONS = 47;
  private static final int METHODID_ADMIN_REVOKE_ALL_TENANT_SESSIONS = 48;
  private static final int METHODID_EMERGENCY_REVOKE = 49;
  private static final int METHODID_ISSUE_MFA_CHALLENGE = 50;
  private static final int METHODID_VERIFY_MFA_CHALLENGE = 51;
  private static final int METHODID_LIST_MFA_FACTORS = 52;
  private static final int METHODID_DISABLE_MFA_FACTOR = 53;
  private static final int METHODID_RENAME_PASSKEY = 54;
  private static final int METHODID_REVOKE_RECOVERY_CODES = 55;
  private static final int METHODID_ADMIN_RESET_MFA = 56;
  private static final int METHODID_LIST_WEB_AUTHN_CREDENTIALS = 57;
  private static final int METHODID_DELETE_WEB_AUTHN_CREDENTIAL = 58;
  private static final int METHODID_CREATE_SERVICE_ACCOUNT_GRANT = 59;
  private static final int METHODID_GET_SERVICE_ACCOUNT_GRANT = 60;
  private static final int METHODID_LIST_SERVICE_ACCOUNT_GRANTS = 61;
  private static final int METHODID_REPLACE_SERVICE_ACCOUNT_GRANT = 62;
  private static final int METHODID_ROTATE_SERVICE_ACCOUNT_IDENTITY = 63;
  private static final int METHODID_TRANSFER_SERVICE_ACCOUNT_GRANT = 64;
  private static final int METHODID_REVOKE_SERVICE_ACCOUNT_GRANT = 65;
  private static final int METHODID_CREATE_CERTIFICATE_BINDING = 66;
  private static final int METHODID_LIST_CERTIFICATE_BINDINGS = 67;
  private static final int METHODID_REVOKE_CERTIFICATE_BINDING = 68;
  private static final int METHODID_CREATE_SERVICE_ACCOUNT_TENANT_MEMBERSHIP = 69;
  private static final int METHODID_LIST_SERVICE_ACCOUNT_TENANT_MEMBERSHIPS = 70;
  private static final int METHODID_REVOKE_SERVICE_ACCOUNT_TENANT_MEMBERSHIP = 71;
  private static final int METHODID_LIST_OWN_TENANT_MEMBERSHIPS = 72;
  private static final int METHODID_EXCHANGE_SERVICE_TOKEN_FOR_TENANT = 73;
  private static final int METHODID_EXCHANGE_TOKEN_FOR_JOB = 74;
  private static final int METHODID_PUT_TENANT_AUTH_POLICY = 75;
  private static final int METHODID_GET_TENANT_AUTH_POLICY = 76;
  private static final int METHODID_SEND_LOGIN_OTP = 77;
  private static final int METHODID_LOGIN_WITH_OTP = 78;
  private static final int METHODID_START_OIDC_LOGIN = 79;
  private static final int METHODID_FINISH_OIDC_LOGIN = 80;
  private static final int METHODID_LOGIN_WITH_OIDC_ID_TOKEN = 81;
  private static final int METHODID_CREATE_INVITATION = 82;
  private static final int METHODID_LIST_INVITATIONS = 83;
  private static final int METHODID_REVOKE_INVITATION = 84;
  private static final int METHODID_RESEND_INVITATION = 85;
  private static final int METHODID_GET_INVITATION = 86;
  private static final int METHODID_START_INVITATION_ACCEPTANCE = 87;
  private static final int METHODID_ACCEPT_INVITATION = 88;
  private static final int METHODID_CHECK_STEP_UP = 89;
  private static final int METHODID_START_DEVICE_AUTHORIZATION = 90;
  private static final int METHODID_GET_DEVICE_AUTHORIZATION = 91;
  private static final int METHODID_APPROVE_DEVICE_AUTHORIZATION = 92;
  private static final int METHODID_DENY_DEVICE_AUTHORIZATION = 93;
  private static final int METHODID_POLL_DEVICE_AUTHORIZATION = 94;

  private static final class MethodHandlers<Req, Resp> implements
      io.grpc.stub.ServerCalls.UnaryMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ServerStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ClientStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.BidiStreamingMethod<Req, Resp> {
    private final AsyncService serviceImpl;
    private final int methodId;

    MethodHandlers(AsyncService serviceImpl, int methodId) {
      this.serviceImpl = serviceImpl;
      this.methodId = methodId;
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public void invoke(Req request, io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        case METHODID_CREATE_USER:
          serviceImpl.createUser((com.udb.core.authn.services.v1.CreateUserRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateUserResponse>) responseObserver);
          break;
        case METHODID_GET_USER:
          serviceImpl.getUser((com.udb.core.authn.services.v1.GetUserRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetUserResponse>) responseObserver);
          break;
        case METHODID_LIST_USERS:
          serviceImpl.listUsers((com.udb.core.authn.services.v1.ListUsersRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListUsersResponse>) responseObserver);
          break;
        case METHODID_UPDATE_USER:
          serviceImpl.updateUser((com.udb.core.authn.services.v1.UpdateUserRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.UpdateUserResponse>) responseObserver);
          break;
        case METHODID_CHANGE_USER_STATUS:
          serviceImpl.changeUserStatus((com.udb.core.authn.services.v1.ChangeUserStatusRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ChangeUserStatusResponse>) responseObserver);
          break;
        case METHODID_ERASE_USER:
          serviceImpl.eraseUser((com.udb.core.authn.services.v1.EraseUserRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EraseUserResponse>) responseObserver);
          break;
        case METHODID_ADMIN_RESET_PASSWORD:
          serviceImpl.adminResetPassword((com.udb.core.authn.services.v1.AdminResetPasswordRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetPasswordResponse>) responseObserver);
          break;
        case METHODID_SET_SERVICE_ACCOUNT_PASSWORD:
          serviceImpl.setServiceAccountPassword((com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse>) responseObserver);
          break;
        case METHODID_ADMIN_SET_TEMPORARY_PASSWORD:
          serviceImpl.adminSetTemporaryPassword((com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse>) responseObserver);
          break;
        case METHODID_COMPLETE_REQUIRED_PASSWORD_CHANGE:
          serviceImpl.completeRequiredPasswordChange((com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse>) responseObserver);
          break;
        case METHODID_SEND_OTP:
          serviceImpl.sendOTP((com.udb.core.authn.services.v1.SendOTPRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendOTPResponse>) responseObserver);
          break;
        case METHODID_VERIFY_OTP:
          serviceImpl.verifyOTP((com.udb.core.authn.services.v1.VerifyOTPRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyOTPResponse>) responseObserver);
          break;
        case METHODID_RESEND_OTP:
          serviceImpl.resendOTP((com.udb.core.authn.services.v1.ResendOTPRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResendOTPResponse>) responseObserver);
          break;
        case METHODID_AUTHENTICATE:
          serviceImpl.authenticate((com.udb.core.authn.services.v1.AuthnRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AuthnResponse>) responseObserver);
          break;
        case METHODID_LOGIN:
          serviceImpl.login((com.udb.core.authn.services.v1.LoginRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginResponse>) responseObserver);
          break;
        case METHODID_REFRESH_TOKEN:
          serviceImpl.refreshToken((com.udb.core.authn.services.v1.RefreshTokenRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RefreshTokenResponse>) responseObserver);
          break;
        case METHODID_LOGOUT:
          serviceImpl.logout((com.udb.core.authn.services.v1.LogoutRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LogoutResponse>) responseObserver);
          break;
        case METHODID_CHANGE_PASSWORD:
          serviceImpl.changePassword((com.udb.core.authn.services.v1.ChangePasswordRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ChangePasswordResponse>) responseObserver);
          break;
        case METHODID_VALIDATE_TOKEN:
          serviceImpl.validateToken((com.udb.core.authn.services.v1.ValidateTokenRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ValidateTokenResponse>) responseObserver);
          break;
        case METHODID_SET_QUICK_UNLOCK_PIN:
          serviceImpl.setQuickUnlockPin((com.udb.core.authn.services.v1.SetQuickUnlockPinRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SetQuickUnlockPinResponse>) responseObserver);
          break;
        case METHODID_VERIFY_QUICK_UNLOCK_PIN:
          serviceImpl.verifyQuickUnlockPin((com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse>) responseObserver);
          break;
        case METHODID_REMOVE_QUICK_UNLOCK_PIN:
          serviceImpl.removeQuickUnlockPin((com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse>) responseObserver);
          break;
        case METHODID_ADMIN_RESET_QUICK_UNLOCK_PIN:
          serviceImpl.adminResetQuickUnlockPin((com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse>) responseObserver);
          break;
        case METHODID_GET_QUICK_UNLOCK_PIN_STATUS:
          serviceImpl.getQuickUnlockPinStatus((com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse>) responseObserver);
          break;
        case METHODID_CREATE_SESSION:
          serviceImpl.createSession((com.udb.core.authn.services.v1.CreateSessionRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateSessionResponse>) responseObserver);
          break;
        case METHODID_REFRESH_SESSION:
          serviceImpl.refreshSession((com.udb.core.authn.services.v1.RefreshSessionRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RefreshSessionResponse>) responseObserver);
          break;
        case METHODID_GET_SESSION:
          serviceImpl.getSession((com.udb.core.authn.services.v1.GetSessionRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetSessionResponse>) responseObserver);
          break;
        case METHODID_LIST_SESSIONS:
          serviceImpl.listSessions((com.udb.core.authn.services.v1.ListSessionsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListSessionsResponse>) responseObserver);
          break;
        case METHODID_REVOKE_SESSION:
          serviceImpl.revokeSession((com.udb.core.authn.services.v1.RevokeSessionRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeSessionResponse>) responseObserver);
          break;
        case METHODID_VALIDATE_CSRF:
          serviceImpl.validateCSRF((com.udb.core.authn.services.v1.ValidateCSRFRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ValidateCSRFResponse>) responseObserver);
          break;
        case METHODID_ENROLL_MFA:
          serviceImpl.enrollMFA((com.udb.core.authn.services.v1.EnrollMFARequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EnrollMFAResponse>) responseObserver);
          break;
        case METHODID_CONFIRM_MFAENROLLMENT:
          serviceImpl.confirmMFAEnrollment((com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse>) responseObserver);
          break;
        case METHODID_GENERATE_RECOVERY_CODES:
          serviceImpl.generateRecoveryCodes((com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse>) responseObserver);
          break;
        case METHODID_PUT_MFA_POLICY:
          serviceImpl.putMfaPolicy((com.udb.core.authn.services.v1.PutMfaPolicyRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PutMfaPolicyResponse>) responseObserver);
          break;
        case METHODID_GET_MFA_POLICY:
          serviceImpl.getMfaPolicy((com.udb.core.authn.services.v1.GetMfaPolicyRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetMfaPolicyResponse>) responseObserver);
          break;
        case METHODID_FORGOT_PASSWORD:
          serviceImpl.forgotPassword((com.udb.core.authn.services.v1.ForgotPasswordRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ForgotPasswordResponse>) responseObserver);
          break;
        case METHODID_RESET_PASSWORD:
          serviceImpl.resetPassword((com.udb.core.authn.services.v1.ResetPasswordRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResetPasswordResponse>) responseObserver);
          break;
        case METHODID_INTROSPECT_TOKEN:
          serviceImpl.introspectToken((com.udb.core.authn.services.v1.IntrospectTokenRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.IntrospectTokenResponse>) responseObserver);
          break;
        case METHODID_SEND_PHONE_VERIFICATION:
          serviceImpl.sendPhoneVerification((com.udb.core.authn.services.v1.SendPhoneVerificationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendPhoneVerificationResponse>) responseObserver);
          break;
        case METHODID_GET_JWKS:
          serviceImpl.getJwks((com.udb.core.authn.services.v1.GetJwksRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetJwksResponse>) responseObserver);
          break;
        case METHODID_START_WEB_AUTHN_REGISTRATION:
          serviceImpl.startWebAuthnRegistration((com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse>) responseObserver);
          break;
        case METHODID_FINISH_WEB_AUTHN_REGISTRATION:
          serviceImpl.finishWebAuthnRegistration((com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse>) responseObserver);
          break;
        case METHODID_START_WEB_AUTHN_AUTHENTICATION:
          serviceImpl.startWebAuthnAuthentication((com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse>) responseObserver);
          break;
        case METHODID_FINISH_WEB_AUTHN_AUTHENTICATION:
          serviceImpl.finishWebAuthnAuthentication((com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse>) responseObserver);
          break;
        case METHODID_LIST_DEVICES:
          serviceImpl.listDevices((com.udb.core.authn.services.v1.ListDevicesRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListDevicesResponse>) responseObserver);
          break;
        case METHODID_REVOKE_DEVICE:
          serviceImpl.revokeDevice((com.udb.core.authn.services.v1.RevokeDeviceRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeDeviceResponse>) responseObserver);
          break;
        case METHODID_ADMIN_REVOKE_SESSION:
          serviceImpl.adminRevokeSession((com.udb.core.authn.services.v1.AdminRevokeSessionRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeSessionResponse>) responseObserver);
          break;
        case METHODID_ADMIN_REVOKE_ALL_USER_SESSIONS:
          serviceImpl.adminRevokeAllUserSessions((com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse>) responseObserver);
          break;
        case METHODID_ADMIN_REVOKE_ALL_TENANT_SESSIONS:
          serviceImpl.adminRevokeAllTenantSessions((com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse>) responseObserver);
          break;
        case METHODID_EMERGENCY_REVOKE:
          serviceImpl.emergencyRevoke((com.udb.core.authn.services.v1.EmergencyRevokeRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.EmergencyRevokeResponse>) responseObserver);
          break;
        case METHODID_ISSUE_MFA_CHALLENGE:
          serviceImpl.issueMfaChallenge((com.udb.core.authn.services.v1.IssueMfaChallengeRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.IssueMfaChallengeResponse>) responseObserver);
          break;
        case METHODID_VERIFY_MFA_CHALLENGE:
          serviceImpl.verifyMfaChallenge((com.udb.core.authn.services.v1.VerifyMfaChallengeRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.VerifyMfaChallengeResponse>) responseObserver);
          break;
        case METHODID_LIST_MFA_FACTORS:
          serviceImpl.listMfaFactors((com.udb.core.authn.services.v1.ListMfaFactorsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListMfaFactorsResponse>) responseObserver);
          break;
        case METHODID_DISABLE_MFA_FACTOR:
          serviceImpl.disableMfaFactor((com.udb.core.authn.services.v1.DisableMfaFactorRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DisableMfaFactorResponse>) responseObserver);
          break;
        case METHODID_RENAME_PASSKEY:
          serviceImpl.renamePasskey((com.udb.core.authn.services.v1.RenamePasskeyRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RenamePasskeyResponse>) responseObserver);
          break;
        case METHODID_REVOKE_RECOVERY_CODES:
          serviceImpl.revokeRecoveryCodes((com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse>) responseObserver);
          break;
        case METHODID_ADMIN_RESET_MFA:
          serviceImpl.adminResetMfa((com.udb.core.authn.services.v1.AdminResetMfaRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AdminResetMfaResponse>) responseObserver);
          break;
        case METHODID_LIST_WEB_AUTHN_CREDENTIALS:
          serviceImpl.listWebAuthnCredentials((com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse>) responseObserver);
          break;
        case METHODID_DELETE_WEB_AUTHN_CREDENTIAL:
          serviceImpl.deleteWebAuthnCredential((com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse>) responseObserver);
          break;
        case METHODID_CREATE_SERVICE_ACCOUNT_GRANT:
          serviceImpl.createServiceAccountGrant((com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse>) responseObserver);
          break;
        case METHODID_GET_SERVICE_ACCOUNT_GRANT:
          serviceImpl.getServiceAccountGrant((com.udb.core.authn.services.v1.GetServiceAccountGrantRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetServiceAccountGrantResponse>) responseObserver);
          break;
        case METHODID_LIST_SERVICE_ACCOUNT_GRANTS:
          serviceImpl.listServiceAccountGrants((com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse>) responseObserver);
          break;
        case METHODID_REPLACE_SERVICE_ACCOUNT_GRANT:
          serviceImpl.replaceServiceAccountGrant((com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse>) responseObserver);
          break;
        case METHODID_ROTATE_SERVICE_ACCOUNT_IDENTITY:
          serviceImpl.rotateServiceAccountIdentity((com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse>) responseObserver);
          break;
        case METHODID_TRANSFER_SERVICE_ACCOUNT_GRANT:
          serviceImpl.transferServiceAccountGrant((com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse>) responseObserver);
          break;
        case METHODID_REVOKE_SERVICE_ACCOUNT_GRANT:
          serviceImpl.revokeServiceAccountGrant((com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse>) responseObserver);
          break;
        case METHODID_CREATE_CERTIFICATE_BINDING:
          serviceImpl.createCertificateBinding((com.udb.core.authn.services.v1.CreateCertificateBindingRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateCertificateBindingResponse>) responseObserver);
          break;
        case METHODID_LIST_CERTIFICATE_BINDINGS:
          serviceImpl.listCertificateBindings((com.udb.core.authn.services.v1.ListCertificateBindingsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListCertificateBindingsResponse>) responseObserver);
          break;
        case METHODID_REVOKE_CERTIFICATE_BINDING:
          serviceImpl.revokeCertificateBinding((com.udb.core.authn.services.v1.RevokeCertificateBindingRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeCertificateBindingResponse>) responseObserver);
          break;
        case METHODID_CREATE_SERVICE_ACCOUNT_TENANT_MEMBERSHIP:
          serviceImpl.createServiceAccountTenantMembership((com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse>) responseObserver);
          break;
        case METHODID_LIST_SERVICE_ACCOUNT_TENANT_MEMBERSHIPS:
          serviceImpl.listServiceAccountTenantMemberships((com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse>) responseObserver);
          break;
        case METHODID_REVOKE_SERVICE_ACCOUNT_TENANT_MEMBERSHIP:
          serviceImpl.revokeServiceAccountTenantMembership((com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse>) responseObserver);
          break;
        case METHODID_LIST_OWN_TENANT_MEMBERSHIPS:
          serviceImpl.listOwnTenantMemberships((com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse>) responseObserver);
          break;
        case METHODID_EXCHANGE_SERVICE_TOKEN_FOR_TENANT:
          serviceImpl.exchangeServiceTokenForTenant((com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse>) responseObserver);
          break;
        case METHODID_EXCHANGE_TOKEN_FOR_JOB:
          serviceImpl.exchangeTokenForJob((com.udb.core.authn.services.v1.ExchangeTokenForJobRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ExchangeTokenForJobResponse>) responseObserver);
          break;
        case METHODID_PUT_TENANT_AUTH_POLICY:
          serviceImpl.putTenantAuthPolicy((com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse>) responseObserver);
          break;
        case METHODID_GET_TENANT_AUTH_POLICY:
          serviceImpl.getTenantAuthPolicy((com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse>) responseObserver);
          break;
        case METHODID_SEND_LOGIN_OTP:
          serviceImpl.sendLoginOtp((com.udb.core.authn.services.v1.SendLoginOtpRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.SendLoginOtpResponse>) responseObserver);
          break;
        case METHODID_LOGIN_WITH_OTP:
          serviceImpl.loginWithOtp((com.udb.core.authn.services.v1.LoginWithOtpRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginWithOtpResponse>) responseObserver);
          break;
        case METHODID_START_OIDC_LOGIN:
          serviceImpl.startOidcLogin((com.udb.core.authn.services.v1.StartOidcLoginRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartOidcLoginResponse>) responseObserver);
          break;
        case METHODID_FINISH_OIDC_LOGIN:
          serviceImpl.finishOidcLogin((com.udb.core.authn.services.v1.FinishOidcLoginRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.FinishOidcLoginResponse>) responseObserver);
          break;
        case METHODID_LOGIN_WITH_OIDC_ID_TOKEN:
          serviceImpl.loginWithOidcIdToken((com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse>) responseObserver);
          break;
        case METHODID_CREATE_INVITATION:
          serviceImpl.createInvitation((com.udb.core.authn.services.v1.CreateInvitationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CreateInvitationResponse>) responseObserver);
          break;
        case METHODID_LIST_INVITATIONS:
          serviceImpl.listInvitations((com.udb.core.authn.services.v1.ListInvitationsRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ListInvitationsResponse>) responseObserver);
          break;
        case METHODID_REVOKE_INVITATION:
          serviceImpl.revokeInvitation((com.udb.core.authn.services.v1.RevokeInvitationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.RevokeInvitationResponse>) responseObserver);
          break;
        case METHODID_RESEND_INVITATION:
          serviceImpl.resendInvitation((com.udb.core.authn.services.v1.ResendInvitationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ResendInvitationResponse>) responseObserver);
          break;
        case METHODID_GET_INVITATION:
          serviceImpl.getInvitation((com.udb.core.authn.services.v1.GetInvitationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetInvitationResponse>) responseObserver);
          break;
        case METHODID_START_INVITATION_ACCEPTANCE:
          serviceImpl.startInvitationAcceptance((com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse>) responseObserver);
          break;
        case METHODID_ACCEPT_INVITATION:
          serviceImpl.acceptInvitation((com.udb.core.authn.services.v1.AcceptInvitationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.AcceptInvitationResponse>) responseObserver);
          break;
        case METHODID_CHECK_STEP_UP:
          serviceImpl.checkStepUp((com.udb.core.authn.services.v1.CheckStepUpRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.CheckStepUpResponse>) responseObserver);
          break;
        case METHODID_START_DEVICE_AUTHORIZATION:
          serviceImpl.startDeviceAuthorization((com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse>) responseObserver);
          break;
        case METHODID_GET_DEVICE_AUTHORIZATION:
          serviceImpl.getDeviceAuthorization((com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse>) responseObserver);
          break;
        case METHODID_APPROVE_DEVICE_AUTHORIZATION:
          serviceImpl.approveDeviceAuthorization((com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse>) responseObserver);
          break;
        case METHODID_DENY_DEVICE_AUTHORIZATION:
          serviceImpl.denyDeviceAuthorization((com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse>) responseObserver);
          break;
        case METHODID_POLL_DEVICE_AUTHORIZATION:
          serviceImpl.pollDeviceAuthorization((com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest) request,
              (io.grpc.stub.StreamObserver<com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse>) responseObserver);
          break;
        default:
          throw new AssertionError();
      }
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public io.grpc.stub.StreamObserver<Req> invoke(
        io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        default:
          throw new AssertionError();
      }
    }
  }

  public static final io.grpc.ServerServiceDefinition bindService(AsyncService service) {
    return io.grpc.ServerServiceDefinition.builder(getServiceDescriptor())
        .<com.udb.core.authn.services.v1.CreateUserRequest, com.udb.core.authn.services.v1.CreateUserResponse>addMethod(
          getCreateUserMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.CreateUserRequest, com.udb.core.authn.services.v1.CreateUserResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.CreateUserRequest,
              com.udb.core.authn.services.v1.CreateUserResponse>(
                service, METHODID_CREATE_USER)))
        .<com.udb.core.authn.services.v1.GetUserRequest, com.udb.core.authn.services.v1.GetUserResponse>addMethod(
          getGetUserMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetUserRequest, com.udb.core.authn.services.v1.GetUserResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetUserRequest,
              com.udb.core.authn.services.v1.GetUserResponse>(
                service, METHODID_GET_USER)))
        .<com.udb.core.authn.services.v1.ListUsersRequest, com.udb.core.authn.services.v1.ListUsersResponse>addMethod(
          getListUsersMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListUsersRequest, com.udb.core.authn.services.v1.ListUsersResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListUsersRequest,
              com.udb.core.authn.services.v1.ListUsersResponse>(
                service, METHODID_LIST_USERS)))
        .<com.udb.core.authn.services.v1.UpdateUserRequest, com.udb.core.authn.services.v1.UpdateUserResponse>addMethod(
          getUpdateUserMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.UpdateUserRequest, com.udb.core.authn.services.v1.UpdateUserResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.UpdateUserRequest,
              com.udb.core.authn.services.v1.UpdateUserResponse>(
                service, METHODID_UPDATE_USER)))
        .<com.udb.core.authn.services.v1.ChangeUserStatusRequest, com.udb.core.authn.services.v1.ChangeUserStatusResponse>addMethod(
          getChangeUserStatusMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ChangeUserStatusRequest, com.udb.core.authn.services.v1.ChangeUserStatusResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ChangeUserStatusRequest,
              com.udb.core.authn.services.v1.ChangeUserStatusResponse>(
                service, METHODID_CHANGE_USER_STATUS)))
        .<com.udb.core.authn.services.v1.EraseUserRequest, com.udb.core.authn.services.v1.EraseUserResponse>addMethod(
          getEraseUserMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.EraseUserRequest, com.udb.core.authn.services.v1.EraseUserResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.EraseUserRequest,
              com.udb.core.authn.services.v1.EraseUserResponse>(
                service, METHODID_ERASE_USER)))
        .<com.udb.core.authn.services.v1.AdminResetPasswordRequest, com.udb.core.authn.services.v1.AdminResetPasswordResponse>addMethod(
          getAdminResetPasswordMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AdminResetPasswordRequest, com.udb.core.authn.services.v1.AdminResetPasswordResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AdminResetPasswordRequest,
              com.udb.core.authn.services.v1.AdminResetPasswordResponse>(
                service, METHODID_ADMIN_RESET_PASSWORD)))
        .<com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest, com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse>addMethod(
          getSetServiceAccountPasswordMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest, com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.SetServiceAccountPasswordRequest,
              com.udb.core.authn.services.v1.SetServiceAccountPasswordResponse>(
                service, METHODID_SET_SERVICE_ACCOUNT_PASSWORD)))
        .<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest, com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse>addMethod(
          getAdminSetTemporaryPasswordMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest, com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AdminSetTemporaryPasswordRequest,
              com.udb.core.authn.services.v1.AdminSetTemporaryPasswordResponse>(
                service, METHODID_ADMIN_SET_TEMPORARY_PASSWORD)))
        .<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest, com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse>addMethod(
          getCompleteRequiredPasswordChangeMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest, com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeRequest,
              com.udb.core.authn.services.v1.CompleteRequiredPasswordChangeResponse>(
                service, METHODID_COMPLETE_REQUIRED_PASSWORD_CHANGE)))
        .<com.udb.core.authn.services.v1.SendOTPRequest, com.udb.core.authn.services.v1.SendOTPResponse>addMethod(
          getSendOTPMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.SendOTPRequest, com.udb.core.authn.services.v1.SendOTPResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.SendOTPRequest,
              com.udb.core.authn.services.v1.SendOTPResponse>(
                service, METHODID_SEND_OTP)))
        .<com.udb.core.authn.services.v1.VerifyOTPRequest, com.udb.core.authn.services.v1.VerifyOTPResponse>addMethod(
          getVerifyOTPMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.VerifyOTPRequest, com.udb.core.authn.services.v1.VerifyOTPResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.VerifyOTPRequest,
              com.udb.core.authn.services.v1.VerifyOTPResponse>(
                service, METHODID_VERIFY_OTP)))
        .<com.udb.core.authn.services.v1.ResendOTPRequest, com.udb.core.authn.services.v1.ResendOTPResponse>addMethod(
          getResendOTPMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ResendOTPRequest, com.udb.core.authn.services.v1.ResendOTPResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ResendOTPRequest,
              com.udb.core.authn.services.v1.ResendOTPResponse>(
                service, METHODID_RESEND_OTP)))
        .<com.udb.core.authn.services.v1.AuthnRequest, com.udb.core.authn.services.v1.AuthnResponse>addMethod(
          getAuthenticateMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AuthnRequest, com.udb.core.authn.services.v1.AuthnResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AuthnRequest,
              com.udb.core.authn.services.v1.AuthnResponse>(
                service, METHODID_AUTHENTICATE)))
        .<com.udb.core.authn.services.v1.LoginRequest, com.udb.core.authn.services.v1.LoginResponse>addMethod(
          getLoginMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.LoginRequest, com.udb.core.authn.services.v1.LoginResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.LoginRequest,
              com.udb.core.authn.services.v1.LoginResponse>(
                service, METHODID_LOGIN)))
        .<com.udb.core.authn.services.v1.RefreshTokenRequest, com.udb.core.authn.services.v1.RefreshTokenResponse>addMethod(
          getRefreshTokenMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RefreshTokenRequest, com.udb.core.authn.services.v1.RefreshTokenResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RefreshTokenRequest,
              com.udb.core.authn.services.v1.RefreshTokenResponse>(
                service, METHODID_REFRESH_TOKEN)))
        .<com.udb.core.authn.services.v1.LogoutRequest, com.udb.core.authn.services.v1.LogoutResponse>addMethod(
          getLogoutMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.LogoutRequest, com.udb.core.authn.services.v1.LogoutResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.LogoutRequest,
              com.udb.core.authn.services.v1.LogoutResponse>(
                service, METHODID_LOGOUT)))
        .<com.udb.core.authn.services.v1.ChangePasswordRequest, com.udb.core.authn.services.v1.ChangePasswordResponse>addMethod(
          getChangePasswordMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ChangePasswordRequest, com.udb.core.authn.services.v1.ChangePasswordResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ChangePasswordRequest,
              com.udb.core.authn.services.v1.ChangePasswordResponse>(
                service, METHODID_CHANGE_PASSWORD)))
        .<com.udb.core.authn.services.v1.ValidateTokenRequest, com.udb.core.authn.services.v1.ValidateTokenResponse>addMethod(
          getValidateTokenMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ValidateTokenRequest, com.udb.core.authn.services.v1.ValidateTokenResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ValidateTokenRequest,
              com.udb.core.authn.services.v1.ValidateTokenResponse>(
                service, METHODID_VALIDATE_TOKEN)))
        .<com.udb.core.authn.services.v1.SetQuickUnlockPinRequest, com.udb.core.authn.services.v1.SetQuickUnlockPinResponse>addMethod(
          getSetQuickUnlockPinMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.SetQuickUnlockPinRequest, com.udb.core.authn.services.v1.SetQuickUnlockPinResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.SetQuickUnlockPinRequest,
              com.udb.core.authn.services.v1.SetQuickUnlockPinResponse>(
                service, METHODID_SET_QUICK_UNLOCK_PIN)))
        .<com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest, com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse>addMethod(
          getVerifyQuickUnlockPinMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest, com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.VerifyQuickUnlockPinRequest,
              com.udb.core.authn.services.v1.VerifyQuickUnlockPinResponse>(
                service, METHODID_VERIFY_QUICK_UNLOCK_PIN)))
        .<com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest, com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse>addMethod(
          getRemoveQuickUnlockPinMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest, com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RemoveQuickUnlockPinRequest,
              com.udb.core.authn.services.v1.RemoveQuickUnlockPinResponse>(
                service, METHODID_REMOVE_QUICK_UNLOCK_PIN)))
        .<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest, com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse>addMethod(
          getAdminResetQuickUnlockPinMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest, com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AdminResetQuickUnlockPinRequest,
              com.udb.core.authn.services.v1.AdminResetQuickUnlockPinResponse>(
                service, METHODID_ADMIN_RESET_QUICK_UNLOCK_PIN)))
        .<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest, com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse>addMethod(
          getGetQuickUnlockPinStatusMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest, com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetQuickUnlockPinStatusRequest,
              com.udb.core.authn.services.v1.GetQuickUnlockPinStatusResponse>(
                service, METHODID_GET_QUICK_UNLOCK_PIN_STATUS)))
        .<com.udb.core.authn.services.v1.CreateSessionRequest, com.udb.core.authn.services.v1.CreateSessionResponse>addMethod(
          getCreateSessionMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.CreateSessionRequest, com.udb.core.authn.services.v1.CreateSessionResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.CreateSessionRequest,
              com.udb.core.authn.services.v1.CreateSessionResponse>(
                service, METHODID_CREATE_SESSION)))
        .<com.udb.core.authn.services.v1.RefreshSessionRequest, com.udb.core.authn.services.v1.RefreshSessionResponse>addMethod(
          getRefreshSessionMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RefreshSessionRequest, com.udb.core.authn.services.v1.RefreshSessionResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RefreshSessionRequest,
              com.udb.core.authn.services.v1.RefreshSessionResponse>(
                service, METHODID_REFRESH_SESSION)))
        .<com.udb.core.authn.services.v1.GetSessionRequest, com.udb.core.authn.services.v1.GetSessionResponse>addMethod(
          getGetSessionMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetSessionRequest, com.udb.core.authn.services.v1.GetSessionResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetSessionRequest,
              com.udb.core.authn.services.v1.GetSessionResponse>(
                service, METHODID_GET_SESSION)))
        .<com.udb.core.authn.services.v1.ListSessionsRequest, com.udb.core.authn.services.v1.ListSessionsResponse>addMethod(
          getListSessionsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListSessionsRequest, com.udb.core.authn.services.v1.ListSessionsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListSessionsRequest,
              com.udb.core.authn.services.v1.ListSessionsResponse>(
                service, METHODID_LIST_SESSIONS)))
        .<com.udb.core.authn.services.v1.RevokeSessionRequest, com.udb.core.authn.services.v1.RevokeSessionResponse>addMethod(
          getRevokeSessionMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RevokeSessionRequest, com.udb.core.authn.services.v1.RevokeSessionResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RevokeSessionRequest,
              com.udb.core.authn.services.v1.RevokeSessionResponse>(
                service, METHODID_REVOKE_SESSION)))
        .<com.udb.core.authn.services.v1.ValidateCSRFRequest, com.udb.core.authn.services.v1.ValidateCSRFResponse>addMethod(
          getValidateCSRFMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ValidateCSRFRequest, com.udb.core.authn.services.v1.ValidateCSRFResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ValidateCSRFRequest,
              com.udb.core.authn.services.v1.ValidateCSRFResponse>(
                service, METHODID_VALIDATE_CSRF)))
        .<com.udb.core.authn.services.v1.EnrollMFARequest, com.udb.core.authn.services.v1.EnrollMFAResponse>addMethod(
          getEnrollMFAMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.EnrollMFARequest, com.udb.core.authn.services.v1.EnrollMFAResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.EnrollMFARequest,
              com.udb.core.authn.services.v1.EnrollMFAResponse>(
                service, METHODID_ENROLL_MFA)))
        .<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest, com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse>addMethod(
          getConfirmMFAEnrollmentMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest, com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ConfirmMFAEnrollmentRequest,
              com.udb.core.authn.services.v1.ConfirmMFAEnrollmentResponse>(
                service, METHODID_CONFIRM_MFAENROLLMENT)))
        .<com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest, com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse>addMethod(
          getGenerateRecoveryCodesMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest, com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GenerateRecoveryCodesRequest,
              com.udb.core.authn.services.v1.GenerateRecoveryCodesResponse>(
                service, METHODID_GENERATE_RECOVERY_CODES)))
        .<com.udb.core.authn.services.v1.PutMfaPolicyRequest, com.udb.core.authn.services.v1.PutMfaPolicyResponse>addMethod(
          getPutMfaPolicyMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.PutMfaPolicyRequest, com.udb.core.authn.services.v1.PutMfaPolicyResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.PutMfaPolicyRequest,
              com.udb.core.authn.services.v1.PutMfaPolicyResponse>(
                service, METHODID_PUT_MFA_POLICY)))
        .<com.udb.core.authn.services.v1.GetMfaPolicyRequest, com.udb.core.authn.services.v1.GetMfaPolicyResponse>addMethod(
          getGetMfaPolicyMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetMfaPolicyRequest, com.udb.core.authn.services.v1.GetMfaPolicyResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetMfaPolicyRequest,
              com.udb.core.authn.services.v1.GetMfaPolicyResponse>(
                service, METHODID_GET_MFA_POLICY)))
        .<com.udb.core.authn.services.v1.ForgotPasswordRequest, com.udb.core.authn.services.v1.ForgotPasswordResponse>addMethod(
          getForgotPasswordMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ForgotPasswordRequest, com.udb.core.authn.services.v1.ForgotPasswordResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ForgotPasswordRequest,
              com.udb.core.authn.services.v1.ForgotPasswordResponse>(
                service, METHODID_FORGOT_PASSWORD)))
        .<com.udb.core.authn.services.v1.ResetPasswordRequest, com.udb.core.authn.services.v1.ResetPasswordResponse>addMethod(
          getResetPasswordMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ResetPasswordRequest, com.udb.core.authn.services.v1.ResetPasswordResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ResetPasswordRequest,
              com.udb.core.authn.services.v1.ResetPasswordResponse>(
                service, METHODID_RESET_PASSWORD)))
        .<com.udb.core.authn.services.v1.IntrospectTokenRequest, com.udb.core.authn.services.v1.IntrospectTokenResponse>addMethod(
          getIntrospectTokenMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.IntrospectTokenRequest, com.udb.core.authn.services.v1.IntrospectTokenResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.IntrospectTokenRequest,
              com.udb.core.authn.services.v1.IntrospectTokenResponse>(
                service, METHODID_INTROSPECT_TOKEN)))
        .<com.udb.core.authn.services.v1.SendPhoneVerificationRequest, com.udb.core.authn.services.v1.SendPhoneVerificationResponse>addMethod(
          getSendPhoneVerificationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.SendPhoneVerificationRequest, com.udb.core.authn.services.v1.SendPhoneVerificationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.SendPhoneVerificationRequest,
              com.udb.core.authn.services.v1.SendPhoneVerificationResponse>(
                service, METHODID_SEND_PHONE_VERIFICATION)))
        .<com.udb.core.authn.services.v1.GetJwksRequest, com.udb.core.authn.services.v1.GetJwksResponse>addMethod(
          getGetJwksMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetJwksRequest, com.udb.core.authn.services.v1.GetJwksResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetJwksRequest,
              com.udb.core.authn.services.v1.GetJwksResponse>(
                service, METHODID_GET_JWKS)))
        .<com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest, com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse>addMethod(
          getStartWebAuthnRegistrationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest, com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.StartWebAuthnRegistrationRequest,
              com.udb.core.authn.services.v1.StartWebAuthnRegistrationResponse>(
                service, METHODID_START_WEB_AUTHN_REGISTRATION)))
        .<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest, com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse>addMethod(
          getFinishWebAuthnRegistrationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest, com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.FinishWebAuthnRegistrationRequest,
              com.udb.core.authn.services.v1.FinishWebAuthnRegistrationResponse>(
                service, METHODID_FINISH_WEB_AUTHN_REGISTRATION)))
        .<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest, com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse>addMethod(
          getStartWebAuthnAuthenticationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest, com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.StartWebAuthnAuthenticationRequest,
              com.udb.core.authn.services.v1.StartWebAuthnAuthenticationResponse>(
                service, METHODID_START_WEB_AUTHN_AUTHENTICATION)))
        .<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest, com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse>addMethod(
          getFinishWebAuthnAuthenticationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest, com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationRequest,
              com.udb.core.authn.services.v1.FinishWebAuthnAuthenticationResponse>(
                service, METHODID_FINISH_WEB_AUTHN_AUTHENTICATION)))
        .<com.udb.core.authn.services.v1.ListDevicesRequest, com.udb.core.authn.services.v1.ListDevicesResponse>addMethod(
          getListDevicesMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListDevicesRequest, com.udb.core.authn.services.v1.ListDevicesResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListDevicesRequest,
              com.udb.core.authn.services.v1.ListDevicesResponse>(
                service, METHODID_LIST_DEVICES)))
        .<com.udb.core.authn.services.v1.RevokeDeviceRequest, com.udb.core.authn.services.v1.RevokeDeviceResponse>addMethod(
          getRevokeDeviceMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RevokeDeviceRequest, com.udb.core.authn.services.v1.RevokeDeviceResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RevokeDeviceRequest,
              com.udb.core.authn.services.v1.RevokeDeviceResponse>(
                service, METHODID_REVOKE_DEVICE)))
        .<com.udb.core.authn.services.v1.AdminRevokeSessionRequest, com.udb.core.authn.services.v1.AdminRevokeSessionResponse>addMethod(
          getAdminRevokeSessionMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AdminRevokeSessionRequest, com.udb.core.authn.services.v1.AdminRevokeSessionResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AdminRevokeSessionRequest,
              com.udb.core.authn.services.v1.AdminRevokeSessionResponse>(
                service, METHODID_ADMIN_REVOKE_SESSION)))
        .<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest, com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse>addMethod(
          getAdminRevokeAllUserSessionsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest, com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsRequest,
              com.udb.core.authn.services.v1.AdminRevokeAllUserSessionsResponse>(
                service, METHODID_ADMIN_REVOKE_ALL_USER_SESSIONS)))
        .<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest, com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse>addMethod(
          getAdminRevokeAllTenantSessionsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest, com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsRequest,
              com.udb.core.authn.services.v1.AdminRevokeAllTenantSessionsResponse>(
                service, METHODID_ADMIN_REVOKE_ALL_TENANT_SESSIONS)))
        .<com.udb.core.authn.services.v1.EmergencyRevokeRequest, com.udb.core.authn.services.v1.EmergencyRevokeResponse>addMethod(
          getEmergencyRevokeMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.EmergencyRevokeRequest, com.udb.core.authn.services.v1.EmergencyRevokeResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.EmergencyRevokeRequest,
              com.udb.core.authn.services.v1.EmergencyRevokeResponse>(
                service, METHODID_EMERGENCY_REVOKE)))
        .<com.udb.core.authn.services.v1.IssueMfaChallengeRequest, com.udb.core.authn.services.v1.IssueMfaChallengeResponse>addMethod(
          getIssueMfaChallengeMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.IssueMfaChallengeRequest, com.udb.core.authn.services.v1.IssueMfaChallengeResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.IssueMfaChallengeRequest,
              com.udb.core.authn.services.v1.IssueMfaChallengeResponse>(
                service, METHODID_ISSUE_MFA_CHALLENGE)))
        .<com.udb.core.authn.services.v1.VerifyMfaChallengeRequest, com.udb.core.authn.services.v1.VerifyMfaChallengeResponse>addMethod(
          getVerifyMfaChallengeMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.VerifyMfaChallengeRequest, com.udb.core.authn.services.v1.VerifyMfaChallengeResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.VerifyMfaChallengeRequest,
              com.udb.core.authn.services.v1.VerifyMfaChallengeResponse>(
                service, METHODID_VERIFY_MFA_CHALLENGE)))
        .<com.udb.core.authn.services.v1.ListMfaFactorsRequest, com.udb.core.authn.services.v1.ListMfaFactorsResponse>addMethod(
          getListMfaFactorsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListMfaFactorsRequest, com.udb.core.authn.services.v1.ListMfaFactorsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListMfaFactorsRequest,
              com.udb.core.authn.services.v1.ListMfaFactorsResponse>(
                service, METHODID_LIST_MFA_FACTORS)))
        .<com.udb.core.authn.services.v1.DisableMfaFactorRequest, com.udb.core.authn.services.v1.DisableMfaFactorResponse>addMethod(
          getDisableMfaFactorMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.DisableMfaFactorRequest, com.udb.core.authn.services.v1.DisableMfaFactorResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.DisableMfaFactorRequest,
              com.udb.core.authn.services.v1.DisableMfaFactorResponse>(
                service, METHODID_DISABLE_MFA_FACTOR)))
        .<com.udb.core.authn.services.v1.RenamePasskeyRequest, com.udb.core.authn.services.v1.RenamePasskeyResponse>addMethod(
          getRenamePasskeyMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RenamePasskeyRequest, com.udb.core.authn.services.v1.RenamePasskeyResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RenamePasskeyRequest,
              com.udb.core.authn.services.v1.RenamePasskeyResponse>(
                service, METHODID_RENAME_PASSKEY)))
        .<com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest, com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse>addMethod(
          getRevokeRecoveryCodesMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest, com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RevokeRecoveryCodesRequest,
              com.udb.core.authn.services.v1.RevokeRecoveryCodesResponse>(
                service, METHODID_REVOKE_RECOVERY_CODES)))
        .<com.udb.core.authn.services.v1.AdminResetMfaRequest, com.udb.core.authn.services.v1.AdminResetMfaResponse>addMethod(
          getAdminResetMfaMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AdminResetMfaRequest, com.udb.core.authn.services.v1.AdminResetMfaResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AdminResetMfaRequest,
              com.udb.core.authn.services.v1.AdminResetMfaResponse>(
                service, METHODID_ADMIN_RESET_MFA)))
        .<com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest, com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse>addMethod(
          getListWebAuthnCredentialsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest, com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListWebAuthnCredentialsRequest,
              com.udb.core.authn.services.v1.ListWebAuthnCredentialsResponse>(
                service, METHODID_LIST_WEB_AUTHN_CREDENTIALS)))
        .<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest, com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse>addMethod(
          getDeleteWebAuthnCredentialMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest, com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.DeleteWebAuthnCredentialRequest,
              com.udb.core.authn.services.v1.DeleteWebAuthnCredentialResponse>(
                service, METHODID_DELETE_WEB_AUTHN_CREDENTIAL)))
        .<com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest, com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse>addMethod(
          getCreateServiceAccountGrantMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest, com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.CreateServiceAccountGrantRequest,
              com.udb.core.authn.services.v1.CreateServiceAccountGrantResponse>(
                service, METHODID_CREATE_SERVICE_ACCOUNT_GRANT)))
        .<com.udb.core.authn.services.v1.GetServiceAccountGrantRequest, com.udb.core.authn.services.v1.GetServiceAccountGrantResponse>addMethod(
          getGetServiceAccountGrantMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetServiceAccountGrantRequest, com.udb.core.authn.services.v1.GetServiceAccountGrantResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetServiceAccountGrantRequest,
              com.udb.core.authn.services.v1.GetServiceAccountGrantResponse>(
                service, METHODID_GET_SERVICE_ACCOUNT_GRANT)))
        .<com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest, com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse>addMethod(
          getListServiceAccountGrantsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest, com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListServiceAccountGrantsRequest,
              com.udb.core.authn.services.v1.ListServiceAccountGrantsResponse>(
                service, METHODID_LIST_SERVICE_ACCOUNT_GRANTS)))
        .<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest, com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse>addMethod(
          getReplaceServiceAccountGrantMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest, com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ReplaceServiceAccountGrantRequest,
              com.udb.core.authn.services.v1.ReplaceServiceAccountGrantResponse>(
                service, METHODID_REPLACE_SERVICE_ACCOUNT_GRANT)))
        .<com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest, com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse>addMethod(
          getRotateServiceAccountIdentityMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest, com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RotateServiceAccountIdentityRequest,
              com.udb.core.authn.services.v1.RotateServiceAccountIdentityResponse>(
                service, METHODID_ROTATE_SERVICE_ACCOUNT_IDENTITY)))
        .<com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest, com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse>addMethod(
          getTransferServiceAccountGrantMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest, com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.TransferServiceAccountGrantRequest,
              com.udb.core.authn.services.v1.TransferServiceAccountGrantResponse>(
                service, METHODID_TRANSFER_SERVICE_ACCOUNT_GRANT)))
        .<com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest, com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse>addMethod(
          getRevokeServiceAccountGrantMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest, com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RevokeServiceAccountGrantRequest,
              com.udb.core.authn.services.v1.RevokeServiceAccountGrantResponse>(
                service, METHODID_REVOKE_SERVICE_ACCOUNT_GRANT)))
        .<com.udb.core.authn.services.v1.CreateCertificateBindingRequest, com.udb.core.authn.services.v1.CreateCertificateBindingResponse>addMethod(
          getCreateCertificateBindingMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.CreateCertificateBindingRequest, com.udb.core.authn.services.v1.CreateCertificateBindingResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.CreateCertificateBindingRequest,
              com.udb.core.authn.services.v1.CreateCertificateBindingResponse>(
                service, METHODID_CREATE_CERTIFICATE_BINDING)))
        .<com.udb.core.authn.services.v1.ListCertificateBindingsRequest, com.udb.core.authn.services.v1.ListCertificateBindingsResponse>addMethod(
          getListCertificateBindingsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListCertificateBindingsRequest, com.udb.core.authn.services.v1.ListCertificateBindingsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListCertificateBindingsRequest,
              com.udb.core.authn.services.v1.ListCertificateBindingsResponse>(
                service, METHODID_LIST_CERTIFICATE_BINDINGS)))
        .<com.udb.core.authn.services.v1.RevokeCertificateBindingRequest, com.udb.core.authn.services.v1.RevokeCertificateBindingResponse>addMethod(
          getRevokeCertificateBindingMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RevokeCertificateBindingRequest, com.udb.core.authn.services.v1.RevokeCertificateBindingResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RevokeCertificateBindingRequest,
              com.udb.core.authn.services.v1.RevokeCertificateBindingResponse>(
                service, METHODID_REVOKE_CERTIFICATE_BINDING)))
        .<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest, com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse>addMethod(
          getCreateServiceAccountTenantMembershipMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest, com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipRequest,
              com.udb.core.authn.services.v1.CreateServiceAccountTenantMembershipResponse>(
                service, METHODID_CREATE_SERVICE_ACCOUNT_TENANT_MEMBERSHIP)))
        .<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest, com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse>addMethod(
          getListServiceAccountTenantMembershipsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest, com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsRequest,
              com.udb.core.authn.services.v1.ListServiceAccountTenantMembershipsResponse>(
                service, METHODID_LIST_SERVICE_ACCOUNT_TENANT_MEMBERSHIPS)))
        .<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest, com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse>addMethod(
          getRevokeServiceAccountTenantMembershipMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest, com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipRequest,
              com.udb.core.authn.services.v1.RevokeServiceAccountTenantMembershipResponse>(
                service, METHODID_REVOKE_SERVICE_ACCOUNT_TENANT_MEMBERSHIP)))
        .<com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest, com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse>addMethod(
          getListOwnTenantMembershipsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest, com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListOwnTenantMembershipsRequest,
              com.udb.core.authn.services.v1.ListOwnTenantMembershipsResponse>(
                service, METHODID_LIST_OWN_TENANT_MEMBERSHIPS)))
        .<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest, com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse>addMethod(
          getExchangeServiceTokenForTenantMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest, com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantRequest,
              com.udb.core.authn.services.v1.ExchangeServiceTokenForTenantResponse>(
                service, METHODID_EXCHANGE_SERVICE_TOKEN_FOR_TENANT)))
        .<com.udb.core.authn.services.v1.ExchangeTokenForJobRequest, com.udb.core.authn.services.v1.ExchangeTokenForJobResponse>addMethod(
          getExchangeTokenForJobMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ExchangeTokenForJobRequest, com.udb.core.authn.services.v1.ExchangeTokenForJobResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ExchangeTokenForJobRequest,
              com.udb.core.authn.services.v1.ExchangeTokenForJobResponse>(
                service, METHODID_EXCHANGE_TOKEN_FOR_JOB)))
        .<com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest, com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse>addMethod(
          getPutTenantAuthPolicyMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest, com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.PutTenantAuthPolicyRequest,
              com.udb.core.authn.services.v1.PutTenantAuthPolicyResponse>(
                service, METHODID_PUT_TENANT_AUTH_POLICY)))
        .<com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest, com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse>addMethod(
          getGetTenantAuthPolicyMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest, com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetTenantAuthPolicyRequest,
              com.udb.core.authn.services.v1.GetTenantAuthPolicyResponse>(
                service, METHODID_GET_TENANT_AUTH_POLICY)))
        .<com.udb.core.authn.services.v1.SendLoginOtpRequest, com.udb.core.authn.services.v1.SendLoginOtpResponse>addMethod(
          getSendLoginOtpMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.SendLoginOtpRequest, com.udb.core.authn.services.v1.SendLoginOtpResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.SendLoginOtpRequest,
              com.udb.core.authn.services.v1.SendLoginOtpResponse>(
                service, METHODID_SEND_LOGIN_OTP)))
        .<com.udb.core.authn.services.v1.LoginWithOtpRequest, com.udb.core.authn.services.v1.LoginWithOtpResponse>addMethod(
          getLoginWithOtpMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.LoginWithOtpRequest, com.udb.core.authn.services.v1.LoginWithOtpResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.LoginWithOtpRequest,
              com.udb.core.authn.services.v1.LoginWithOtpResponse>(
                service, METHODID_LOGIN_WITH_OTP)))
        .<com.udb.core.authn.services.v1.StartOidcLoginRequest, com.udb.core.authn.services.v1.StartOidcLoginResponse>addMethod(
          getStartOidcLoginMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.StartOidcLoginRequest, com.udb.core.authn.services.v1.StartOidcLoginResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.StartOidcLoginRequest,
              com.udb.core.authn.services.v1.StartOidcLoginResponse>(
                service, METHODID_START_OIDC_LOGIN)))
        .<com.udb.core.authn.services.v1.FinishOidcLoginRequest, com.udb.core.authn.services.v1.FinishOidcLoginResponse>addMethod(
          getFinishOidcLoginMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.FinishOidcLoginRequest, com.udb.core.authn.services.v1.FinishOidcLoginResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.FinishOidcLoginRequest,
              com.udb.core.authn.services.v1.FinishOidcLoginResponse>(
                service, METHODID_FINISH_OIDC_LOGIN)))
        .<com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest, com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse>addMethod(
          getLoginWithOidcIdTokenMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest, com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.LoginWithOidcIdTokenRequest,
              com.udb.core.authn.services.v1.LoginWithOidcIdTokenResponse>(
                service, METHODID_LOGIN_WITH_OIDC_ID_TOKEN)))
        .<com.udb.core.authn.services.v1.CreateInvitationRequest, com.udb.core.authn.services.v1.CreateInvitationResponse>addMethod(
          getCreateInvitationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.CreateInvitationRequest, com.udb.core.authn.services.v1.CreateInvitationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.CreateInvitationRequest,
              com.udb.core.authn.services.v1.CreateInvitationResponse>(
                service, METHODID_CREATE_INVITATION)))
        .<com.udb.core.authn.services.v1.ListInvitationsRequest, com.udb.core.authn.services.v1.ListInvitationsResponse>addMethod(
          getListInvitationsMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ListInvitationsRequest, com.udb.core.authn.services.v1.ListInvitationsResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ListInvitationsRequest,
              com.udb.core.authn.services.v1.ListInvitationsResponse>(
                service, METHODID_LIST_INVITATIONS)))
        .<com.udb.core.authn.services.v1.RevokeInvitationRequest, com.udb.core.authn.services.v1.RevokeInvitationResponse>addMethod(
          getRevokeInvitationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.RevokeInvitationRequest, com.udb.core.authn.services.v1.RevokeInvitationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.RevokeInvitationRequest,
              com.udb.core.authn.services.v1.RevokeInvitationResponse>(
                service, METHODID_REVOKE_INVITATION)))
        .<com.udb.core.authn.services.v1.ResendInvitationRequest, com.udb.core.authn.services.v1.ResendInvitationResponse>addMethod(
          getResendInvitationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ResendInvitationRequest, com.udb.core.authn.services.v1.ResendInvitationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ResendInvitationRequest,
              com.udb.core.authn.services.v1.ResendInvitationResponse>(
                service, METHODID_RESEND_INVITATION)))
        .<com.udb.core.authn.services.v1.GetInvitationRequest, com.udb.core.authn.services.v1.GetInvitationResponse>addMethod(
          getGetInvitationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetInvitationRequest, com.udb.core.authn.services.v1.GetInvitationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetInvitationRequest,
              com.udb.core.authn.services.v1.GetInvitationResponse>(
                service, METHODID_GET_INVITATION)))
        .<com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest, com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse>addMethod(
          getStartInvitationAcceptanceMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest, com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.StartInvitationAcceptanceRequest,
              com.udb.core.authn.services.v1.StartInvitationAcceptanceResponse>(
                service, METHODID_START_INVITATION_ACCEPTANCE)))
        .<com.udb.core.authn.services.v1.AcceptInvitationRequest, com.udb.core.authn.services.v1.AcceptInvitationResponse>addMethod(
          getAcceptInvitationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.AcceptInvitationRequest, com.udb.core.authn.services.v1.AcceptInvitationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.AcceptInvitationRequest,
              com.udb.core.authn.services.v1.AcceptInvitationResponse>(
                service, METHODID_ACCEPT_INVITATION)))
        .<com.udb.core.authn.services.v1.CheckStepUpRequest, com.udb.core.authn.services.v1.CheckStepUpResponse>addMethod(
          getCheckStepUpMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.CheckStepUpRequest, com.udb.core.authn.services.v1.CheckStepUpResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.CheckStepUpRequest,
              com.udb.core.authn.services.v1.CheckStepUpResponse>(
                service, METHODID_CHECK_STEP_UP)))
        .<com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest, com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse>addMethod(
          getStartDeviceAuthorizationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest, com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.StartDeviceAuthorizationRequest,
              com.udb.core.authn.services.v1.StartDeviceAuthorizationResponse>(
                service, METHODID_START_DEVICE_AUTHORIZATION)))
        .<com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest, com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse>addMethod(
          getGetDeviceAuthorizationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest, com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.GetDeviceAuthorizationRequest,
              com.udb.core.authn.services.v1.GetDeviceAuthorizationResponse>(
                service, METHODID_GET_DEVICE_AUTHORIZATION)))
        .<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest, com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse>addMethod(
          getApproveDeviceAuthorizationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest, com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.ApproveDeviceAuthorizationRequest,
              com.udb.core.authn.services.v1.ApproveDeviceAuthorizationResponse>(
                service, METHODID_APPROVE_DEVICE_AUTHORIZATION)))
        .<com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest, com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse>addMethod(
          getDenyDeviceAuthorizationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest, com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.DenyDeviceAuthorizationRequest,
              com.udb.core.authn.services.v1.DenyDeviceAuthorizationResponse>(
                service, METHODID_DENY_DEVICE_AUTHORIZATION)))
        .<com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest, com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse>addMethod(
          getPollDeviceAuthorizationMethod(),
          io.grpc.stub.ServerCalls.<com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest, com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse>asyncUnaryCall(
            new MethodHandlers<
              com.udb.core.authn.services.v1.PollDeviceAuthorizationRequest,
              com.udb.core.authn.services.v1.PollDeviceAuthorizationResponse>(
                service, METHODID_POLL_DEVICE_AUTHORIZATION)))
        .build();
  }

  private static abstract class AuthnServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoFileDescriptorSupplier, io.grpc.protobuf.ProtoServiceDescriptorSupplier {
    AuthnServiceBaseDescriptorSupplier() {}

    @java.lang.Override
    public com.google.protobuf.Descriptors.FileDescriptor getFileDescriptor() {
      return com.udb.core.authn.services.v1.AuthnServiceProto.getDescriptor();
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.ServiceDescriptor getServiceDescriptor() {
      return getFileDescriptor().findServiceByName("AuthnService");
    }
  }

  private static final class AuthnServiceFileDescriptorSupplier
      extends AuthnServiceBaseDescriptorSupplier {
    AuthnServiceFileDescriptorSupplier() {}
  }

  private static final class AuthnServiceMethodDescriptorSupplier
      extends AuthnServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoMethodDescriptorSupplier {
    private final java.lang.String methodName;

    AuthnServiceMethodDescriptorSupplier(java.lang.String methodName) {
      this.methodName = methodName;
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.MethodDescriptor getMethodDescriptor() {
      return getServiceDescriptor().findMethodByName(methodName);
    }
  }

  private static volatile io.grpc.ServiceDescriptor serviceDescriptor;

  public static io.grpc.ServiceDescriptor getServiceDescriptor() {
    io.grpc.ServiceDescriptor result = serviceDescriptor;
    if (result == null) {
      synchronized (AuthnServiceGrpc.class) {
        result = serviceDescriptor;
        if (result == null) {
          serviceDescriptor = result = io.grpc.ServiceDescriptor.newBuilder(SERVICE_NAME)
              .setSchemaDescriptor(new AuthnServiceFileDescriptorSupplier())
              .addMethod(getCreateUserMethod())
              .addMethod(getGetUserMethod())
              .addMethod(getListUsersMethod())
              .addMethod(getUpdateUserMethod())
              .addMethod(getChangeUserStatusMethod())
              .addMethod(getEraseUserMethod())
              .addMethod(getAdminResetPasswordMethod())
              .addMethod(getSetServiceAccountPasswordMethod())
              .addMethod(getAdminSetTemporaryPasswordMethod())
              .addMethod(getCompleteRequiredPasswordChangeMethod())
              .addMethod(getSendOTPMethod())
              .addMethod(getVerifyOTPMethod())
              .addMethod(getResendOTPMethod())
              .addMethod(getAuthenticateMethod())
              .addMethod(getLoginMethod())
              .addMethod(getRefreshTokenMethod())
              .addMethod(getLogoutMethod())
              .addMethod(getChangePasswordMethod())
              .addMethod(getValidateTokenMethod())
              .addMethod(getSetQuickUnlockPinMethod())
              .addMethod(getVerifyQuickUnlockPinMethod())
              .addMethod(getRemoveQuickUnlockPinMethod())
              .addMethod(getAdminResetQuickUnlockPinMethod())
              .addMethod(getGetQuickUnlockPinStatusMethod())
              .addMethod(getCreateSessionMethod())
              .addMethod(getRefreshSessionMethod())
              .addMethod(getGetSessionMethod())
              .addMethod(getListSessionsMethod())
              .addMethod(getRevokeSessionMethod())
              .addMethod(getValidateCSRFMethod())
              .addMethod(getEnrollMFAMethod())
              .addMethod(getConfirmMFAEnrollmentMethod())
              .addMethod(getGenerateRecoveryCodesMethod())
              .addMethod(getPutMfaPolicyMethod())
              .addMethod(getGetMfaPolicyMethod())
              .addMethod(getForgotPasswordMethod())
              .addMethod(getResetPasswordMethod())
              .addMethod(getIntrospectTokenMethod())
              .addMethod(getSendPhoneVerificationMethod())
              .addMethod(getGetJwksMethod())
              .addMethod(getStartWebAuthnRegistrationMethod())
              .addMethod(getFinishWebAuthnRegistrationMethod())
              .addMethod(getStartWebAuthnAuthenticationMethod())
              .addMethod(getFinishWebAuthnAuthenticationMethod())
              .addMethod(getListDevicesMethod())
              .addMethod(getRevokeDeviceMethod())
              .addMethod(getAdminRevokeSessionMethod())
              .addMethod(getAdminRevokeAllUserSessionsMethod())
              .addMethod(getAdminRevokeAllTenantSessionsMethod())
              .addMethod(getEmergencyRevokeMethod())
              .addMethod(getIssueMfaChallengeMethod())
              .addMethod(getVerifyMfaChallengeMethod())
              .addMethod(getListMfaFactorsMethod())
              .addMethod(getDisableMfaFactorMethod())
              .addMethod(getRenamePasskeyMethod())
              .addMethod(getRevokeRecoveryCodesMethod())
              .addMethod(getAdminResetMfaMethod())
              .addMethod(getListWebAuthnCredentialsMethod())
              .addMethod(getDeleteWebAuthnCredentialMethod())
              .addMethod(getCreateServiceAccountGrantMethod())
              .addMethod(getGetServiceAccountGrantMethod())
              .addMethod(getListServiceAccountGrantsMethod())
              .addMethod(getReplaceServiceAccountGrantMethod())
              .addMethod(getRotateServiceAccountIdentityMethod())
              .addMethod(getTransferServiceAccountGrantMethod())
              .addMethod(getRevokeServiceAccountGrantMethod())
              .addMethod(getCreateCertificateBindingMethod())
              .addMethod(getListCertificateBindingsMethod())
              .addMethod(getRevokeCertificateBindingMethod())
              .addMethod(getCreateServiceAccountTenantMembershipMethod())
              .addMethod(getListServiceAccountTenantMembershipsMethod())
              .addMethod(getRevokeServiceAccountTenantMembershipMethod())
              .addMethod(getListOwnTenantMembershipsMethod())
              .addMethod(getExchangeServiceTokenForTenantMethod())
              .addMethod(getExchangeTokenForJobMethod())
              .addMethod(getPutTenantAuthPolicyMethod())
              .addMethod(getGetTenantAuthPolicyMethod())
              .addMethod(getSendLoginOtpMethod())
              .addMethod(getLoginWithOtpMethod())
              .addMethod(getStartOidcLoginMethod())
              .addMethod(getFinishOidcLoginMethod())
              .addMethod(getLoginWithOidcIdTokenMethod())
              .addMethod(getCreateInvitationMethod())
              .addMethod(getListInvitationsMethod())
              .addMethod(getRevokeInvitationMethod())
              .addMethod(getResendInvitationMethod())
              .addMethod(getGetInvitationMethod())
              .addMethod(getStartInvitationAcceptanceMethod())
              .addMethod(getAcceptInvitationMethod())
              .addMethod(getCheckStepUpMethod())
              .addMethod(getStartDeviceAuthorizationMethod())
              .addMethod(getGetDeviceAuthorizationMethod())
              .addMethod(getApproveDeviceAuthorizationMethod())
              .addMethod(getDenyDeviceAuthorizationMethod())
              .addMethod(getPollDeviceAuthorizationMethod())
              .build();
        }
      }
    }
    return result;
  }
}
