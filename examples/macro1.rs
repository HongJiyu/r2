macro_rules! mymacro {
    // 生成enum，并且可以基于数值生成枚举
    ($(($num:expr,$topic:ident)),+) => {
        #[derive(Debug)]
        pub enum SubTopic {
            $($topic),+
        }
        impl SubTopic {
            pub fn from_i(s: u32) -> Option<SubTopic> {
                match s {
                    $($num => Some(SubTopic::$topic),)*
                    _ => None,
                }
            }
        }
    };
    // 生成vec
    ($($a1:expr,$a2:expr),*)=>{
      {
          let mut vec1 = Vec::new();
        $(
            vec1.push($a1);
        )*
        vec1
      }
    };
    // 生成struct
    ($($b1:ident, $b2:ident, $b3:ty),*)=>{
     $(
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        struct $b1 {
          $b2: $b3
        }
     )*
    };
    // 空的
    () =>{};
}
mymacro![(1, IPU), (2, TE1)];
mymacro!(User, name, String);

fn main() {
    println!("{:?}", SubTopic::from_i(2));
    println!("{:?}", SubTopic::from_i(10));

    println!("{:?}", mymacro![1, 2, 3, 4]);

    println!(
        "{:?}",
        User {
            name: "hjy".to_string()
        }
    );
}
