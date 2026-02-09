use std::time::Instant;

#[derive(Debug, Clone)]
struct OriginalChunkBuffer {
    buffer_stack: Vec<u8>,
    message_size: usize,
    flags: i32,
}

impl Default for OriginalChunkBuffer {
    fn default() -> Self {
        Self {
            buffer_stack: Vec::new(),
            message_size: 0,
            flags: 0,
        }
    }
}

impl OriginalChunkBuffer {
    fn new() -> Self {
        Self::default()
    }

    // 原始版本 - 有性能问题
    fn receive_original(&mut self, data: &[u8]) -> Vec<(Vec<u8>, i32)> {
        self.buffer_stack.extend_from_slice(data);
        let mut messages = Vec::new();

        loop {
            if self.message_size == 0 && self.buffer_stack.len() >= 8 {
                self.message_size = u32::from_be_bytes([
                    self.buffer_stack[0],
                    self.buffer_stack[1],
                    self.buffer_stack[2],
                    self.buffer_stack[3],
                ]) as usize;

                self.flags = i32::from_be_bytes([
                    self.buffer_stack[4],
                    self.buffer_stack[5],
                    self.buffer_stack[6],
                    self.buffer_stack[7],
                ]);
            }

            if self.message_size != 0 && self.buffer_stack.len() >= self.message_size + 8 {
                let message_data = self.buffer_stack[8..8 + self.message_size].to_vec();
                self.message_size = 0;
                self.buffer_stack = self.buffer_stack[8 + message_data.len()..].to_vec();
                messages.push((message_data, self.flags));
                if self.buffer_stack.len() <= 8 {
                    break;
                }
            } else {
                break;
            }
        }

        messages
    }

    // 优化版本 - 使用偏移量
    fn receive_optimized(&mut self, data: &[u8]) -> Vec<(Vec<u8>, i32)> {
        self.buffer_stack.extend_from_slice(data);
        let mut messages = Vec::new();
        let mut offset = 0;

        loop {
            if self.message_size == 0 && offset + 8 <= self.buffer_stack.len() {
                self.message_size = u32::from_be_bytes([
                    self.buffer_stack[offset],
                    self.buffer_stack[offset + 1],
                    self.buffer_stack[offset + 2],
                    self.buffer_stack[offset + 3],
                ]) as usize;

                self.flags = i32::from_be_bytes([
                    self.buffer_stack[offset + 4],
                    self.buffer_stack[offset + 5],
                    self.buffer_stack[offset + 6],
                    self.buffer_stack[offset + 7],
                ]);
            }

            if self.message_size != 0 && offset + 8 + self.message_size <= self.buffer_stack.len() {
                let message_data = self.buffer_stack[offset + 8..offset + 8 + self.message_size].to_vec();
                self.message_size = 0;
                offset += 8 + message_data.len();
                messages.push((message_data, self.flags));
                if offset + 8 > self.buffer_stack.len() {
                    break;
                }
            } else {
                break;
            }
        }

        if offset > 0 {
            self.buffer_stack.drain(0..offset);
        }

        messages
    }
}

fn main() {
    println!("性能测试：比较原始版本和优化版本的 receive 函数");
    
    // 创建测试数据 - 1000 个消息
    let mut test_data = Vec::new();
    for i in 0..1000 {
        let msg_size = (i % 100 + 10) as u32;
        let flags = i as i32;
        
        test_data.extend_from_slice(&msg_size.to_be_bytes());
        test_data.extend_from_slice(&flags.to_be_bytes());
        test_data.extend_from_slice(&vec![0u8; msg_size as usize]);
    }
    
    println!("测试数据大小: {} bytes ({} 个消息)", test_data.len(), 1000);
    
    // 测试原始版本
    let mut original_buffer = OriginalChunkBuffer::new();
    let start = Instant::now();
    let original_messages = original_buffer.receive_original(&test_data);
    let original_duration = start.elapsed();
    
    println!("原始版本:");
    println!("  处理时间: {:?}", original_duration);
    println!("  处理消息数: {}", original_messages.len());
    
    // 测试优化版本
    let mut optimized_buffer = OriginalChunkBuffer::new();
    let start = Instant::now();
    let optimized_messages = optimized_buffer.receive_optimized(&test_data);
    let optimized_duration = start.elapsed();
    
    println!("优化版本:");
    println!("  处理时间: {:?}", optimized_duration);
    println!("  处理消息数: {}", optimized_messages.len());
    
    // 计算性能提升
    let speedup = original_duration.as_nanos() as f64 / optimized_duration.as_nanos() as f64;
    println!("性能提升: {:.2}x", speedup);
    
    // 验证结果一致性
    assert_eq!(original_messages.len(), optimized_messages.len());
    for (i, (orig, opt)) in original_messages.iter().zip(optimized_messages.iter()).enumerate() {
        assert_eq!(orig.0, opt.0, "消息 {} 内容不匹配", i);
        assert_eq!(orig.1, opt.1, "消息 {} 标志位不匹配", i);
    }
    
    println!("测试通过：两个版本结果一致！");
}